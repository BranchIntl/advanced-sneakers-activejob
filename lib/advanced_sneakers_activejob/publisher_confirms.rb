# frozen_string_literal: true

module AdvancedSneakersActiveJob
  # Adds RabbitMQ publisher confirms to a publisher. It is off unless the publisher is made
  # with `publisher_confirms: true`.
  #
  # When it is on, every channel of the publisher is in confirm mode. After each publish the
  # publisher waits for the broker to confirm that one message. The wait runs inside the
  # publisher mutex, right after Bunny writes the message, so one wait covers exactly one
  # message. If the confirm fails, the publisher publishes the same message again, up to
  # `config.publisher_confirm_attempts` times in total. Then it raises
  # AdvancedSneakersActiveJob::PublishNotConfirmed.
  #
  # A confirm fails when:
  #   * the broker sends basic.nack;
  #   * Bunny::Channel#wait_for_confirms raises Timeout::Error (Bunny connection
  #     continuation_timeout, 15 seconds by default) or a connection or channel error;
  #   * the connection recovered between the publish and the end of the wait. Bunny clears
  #     the unconfirmed set when it recovers a channel, so a wait that starts after the
  #     recovery returns true for a message that the broker may never have received.
  #
  # The publisher catches these failures itself. BunnyPublisher::Base#with_errors_handling
  # retries Timeout::Error with no limit while the connection can recover, so a confirm failure
  # must not reach it.
  #
  # With Bunny 3.1 and later, a wait that starts while Bunny recovers the connection raises
  # Bunny::ChannelAlreadyClosed, and that attempt fails. The next attempt publishes through
  # BunnyPublisher::Base#with_errors_handling, which waits until Bunny reopens the same channel.
  #
  # #publish_batch publishes many messages and waits for their confirms once. See its comment.
  module PublisherConfirms
    CONFIRM_WAIT_ERRORS = [
      Timeout::Error,
      Bunny::ChannelAlreadyClosed,
      Bunny::ConnectionClosedError,
      Bunny::NetworkFailure,
      Bunny::ConnectionLevelException
    ].freeze

    RECOVERED = 'connection recovered before the confirm'
    CHANNEL_REPLACED = 'channel replaced before the confirm'

    # One message of #publish_batch. #channel, #tag and #transport tell where its last publish went.
    # #unconfirmed is the reason why the last confirm failed. #error is the final error.
    BatchEntry = Struct.new(:message, :options, :channel, :tag, :transport, :unconfirmed, :error)

    def initialize(publisher_confirms: false, **)
      @publisher_confirms = publisher_confirms ? true : false

      super(**)
    end

    def publisher_confirms?
      @publisher_confirms
    end

    # Publishes the messages ([message, options] pairs) and returns one element for each of them, in
    # the same order: nil when the publish returned, or the error that stopped it. An error for one
    # message does not stop the other messages.
    #
    # With publisher confirms on, the publisher does not wait after each message. It writes all the
    # messages, then waits once for the broker to confirm all of them. This costs about one broker
    # round trip for the batch instead of one for each message. Then it publishes again only the
    # messages whose confirm failed, in a new batch, up to config.publisher_confirm_attempts times in
    # total. A message that is still not confirmed gets an AdvancedSneakersActiveJob::PublishNotConfirmed.
    # The reasons for a failed confirm are the same as for one message (see the module comment). The
    # delivery tag of each message tells which messages the broker nacked. When the connection
    # recovered or the channel changed after a publish, the confirm of that message is lost, and the
    # message is published again.
    #
    # The publisher holds its lock for the whole batch, so other threads that publish through the
    # same publisher wait until the batch is confirmed.
    def publish_batch(messages)
      return messages.map { |message, options| publish_or_error(message, options || {}) } unless publisher_confirms?

      @mutex.synchronize do
        entries = messages.map { |message, options| BatchEntry.new(message, options || {}) }
        confirm_batch(entries)
        entries.map(&:error)
      end
    end

    private

    def ensure_connection!
      super

      return unless publisher_confirms?

      enable_confirm_mode
      # The last step before Bunny writes the message. See #confirm_failure.
      @publish_transport = connection.transport
    end

    def reset_exchange!
      super

      enable_confirm_mode if publisher_confirms?
    end

    # Bunny enables confirm mode again by itself on the channels that it recovers.
    def enable_confirm_mode
      return if channel.using_publisher_confirmations? || !channel.open?

      channel.confirm_select
    end

    # BunnyPublisher::Base#publish and BunnyPublisher::Mandatory#process_returned_message call
    # this inside the publisher mutex, with a block that publishes one message.
    def with_errors_handling(&block)
      return super unless publisher_confirms?
      return record_batch_publish(super) if @batch_entry

      attempts = publisher_confirm_attempts
      failure = nil

      attempts.times do |attempt|
        result = super(&block)
        failure = confirm_failure
        return result if failure.nil?

        log_unconfirmed(failure, attempt: attempt + 1, attempts: attempts)
      end

      publish_not_confirmed(failure, attempts: attempts)
    end

    def log_unconfirmed(failure, attempt:, attempts:)
      logger.warn do
        "#{self.class.name}: broker did not confirm message with routing_key [#{message_options[:routing_key]}] " \
          "(#{failure}), attempt #{attempt} of #{attempts}"
      end
    end

    # Returns nil when the broker confirmed the message, or the reason when it did not.
    def confirm_failure
      return 'basic.nack' unless channel.wait_for_confirms
      return 'connection recovered before the confirm' unless connection.transport.equal?(@publish_transport)

      nil
    rescue *CONFIRM_WAIT_ERRORS => e
      e.class.name
    end

    def publish_not_confirmed(failure, attempts:)
      error_message = "#{self.class.name}: broker did not confirm message with routing_key " \
                      "[#{message_options[:routing_key]}] after #{attempts} attempts (last failure: #{failure})"

      # BunnyPublisher::Mandatory republishes unrouted messages in a background thread. Nobody can
      # rescue an error there, so log it.
      if @unrouted_message_processing
        logger.error { error_message }
        return
      end

      raise PublishNotConfirmed, error_message
    end

    def publish_or_error(message, options)
      publish(message, options)
      nil
    rescue StandardError => e
      e
    end

    def confirm_batch(entries)
      attempts = publisher_confirm_attempts
      pending = (1..attempts).reduce(entries) do |current, attempt|
        break current if current.empty?

        confirm_batch_attempt(current, attempt: attempt, attempts: attempts)
      end

      pending.each { |entry| entry.error = PublishNotConfirmed.new(batch_not_confirmed_message(entry, attempts: attempts)) }
    end

    # Publishes the entries and waits once for their confirms. Returns the entries that the broker did not confirm.
    def confirm_batch_attempt(pending, attempt:, attempts:)
      publish_batch_entries(pending)
      wait_for_batch_confirms(pending.select { |entry| entry.error.nil? })

      unconfirmed = pending.select(&:unconfirmed)
      log_unconfirmed_batch(unconfirmed, total: pending.size, attempt: attempt, attempts: attempts) if unconfirmed.any?
      unconfirmed
    end

    def publish_batch_entries(entries)
      entries.each do |entry|
        entry.unconfirmed = nil
        @batch_entry = entry
        publish(entry.message, entry.options)
      rescue StandardError => e
        entry.error = e
      ensure
        @batch_entry = nil
      end
    end

    # Called by #with_errors_handling after the block published the message of @batch_entry. Bunny
    # gives the message the delivery tag next_publish_seq_no and then adds one to it.
    def record_batch_publish(result)
      @batch_entry.channel = channel
      @batch_entry.tag = channel.next_publish_seq_no - 1
      @batch_entry.transport = @publish_transport
      result
    end

    def wait_for_batch_confirms(entries)
      confirm_channel = channel
      transport = connection.transport
      waited = entries_on_channel(entries, confirm_channel, transport)
      return if waited.empty?

      all_acked, failure = wait_for_confirms_once(confirm_channel, transport)
      waited.each do |entry|
        entry.unconfirmed = failure || (all_acked ? nil : nacked_reason(confirm_channel, entry))
      end
    end

    # A message that was published on another channel or connection is lost for this wait: marks it
    # unconfirmed. Returns the other entries.
    def entries_on_channel(entries, confirm_channel, transport)
      entries.reject do |entry|
        next false if entry.channel.equal?(confirm_channel) && entry.transport.equal?(transport)

        entry.unconfirmed = entry.transport.equal?(transport) ? CHANNEL_REPLACED : RECOVERED
      end
    end

    # Returns [all_acked, failure]. failure is nil when the wait ended on the same connection, or the
    # reason why the wait failed.
    def wait_for_confirms_once(confirm_channel, transport)
      all_acked = confirm_channel.wait_for_confirms
      return [false, RECOVERED] unless connection.transport.equal?(transport)

      [all_acked, nil]
    rescue *CONFIRM_WAIT_ERRORS => e
      [false, e.class.name]
    end

    def nacked_reason(confirm_channel, entry)
      'basic.nack' if confirm_channel.nacked_set.include?(entry.tag)
    end

    def log_unconfirmed_batch(unconfirmed, total:, attempt:, attempts:)
      reasons = unconfirmed.map(&:unconfirmed).tally.map { |reason, count| "#{reason}: #{count}" }.join(', ')

      logger.warn do
        "#{self.class.name}: broker did not confirm #{unconfirmed.size} of #{total} messages (#{reasons}), " \
          "attempt #{attempt} of #{attempts}"
      end
    end

    def batch_not_confirmed_message(entry, attempts:)
      "#{self.class.name}: broker did not confirm message with routing_key [#{entry.options[:routing_key]}] " \
        "after #{attempts} attempts (last failure: #{entry.unconfirmed})"
    end

    def publisher_confirm_attempts
      [AdvancedSneakersActiveJob.config.publisher_confirm_attempts.to_i, 1].max
    end
  end
end

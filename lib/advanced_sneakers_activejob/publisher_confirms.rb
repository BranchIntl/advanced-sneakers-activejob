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
  module PublisherConfirms
    CONFIRM_WAIT_ERRORS = [
      Timeout::Error,
      Bunny::ChannelAlreadyClosed,
      Bunny::ConnectionClosedError,
      Bunny::NetworkFailure,
      Bunny::ConnectionLevelException
    ].freeze

    def initialize(publisher_confirms: false, **)
      @publisher_confirms = publisher_confirms ? true : false

      super(**)
    end

    def publisher_confirms?
      @publisher_confirms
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

    def publisher_confirm_attempts
      [AdvancedSneakersActiveJob.config.publisher_confirm_attempts.to_i, 1].max
    end
  end
end

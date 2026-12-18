# frozen_string_literal: true

# Vendored from bunny-publisher 0.2.0, Copyright (c) 2020 Rustam Sharshenov, MIT licence
# (see LICENSE.txt in this directory). Changed: the module namespace, #with_errors_handling
# waits for Bunny to reopen a channel that a connection recovery closed (#wait_until_channel_recovered),
# the publish lock is a Monitor, so that PublisherConfirms#publish_batch can call #publish while it
# holds the lock, publish_connection can be a callable that builds the publisher's own connection, and
# config.on_publish_rejected gets the broker's reason when the broker closes the publish channel.

module AdvancedSneakersActiveJob
  module BunnyPublisher
    # Based on Publisher of Sneakers
    # https://github.com/jondot/sneakers/blob/ed620b642b447701be490666ee284cf7d60ccf22/lib/sneakers/publisher.rb
    class Base
      include Callbacks

      # A list of errors that can be fixed by a connection recovery
      RETRIABLE_ERRORS = [
        Bunny::ConnectionClosedError,
        Bunny::NetworkFailure,
        Bunny::ConnectionLevelException,
        Timeout::Error # can be raised by Bunny::Channel#with_continuation_timeout
      ].freeze

      # RabbitMQ starts the reason of a channel error with its AMQP name. Bunny::ChannelAlreadyClosed
      # carries only the reason, not the code.
      CHANNEL_ERROR_CODES = {
        'ACCESS_REFUSED' => 403,
        'NOT_FOUND' => 404,
        'RESOURCE_LOCKED' => 405,
        'PRECONDITION_FAILED' => 406
      }.freeze

      RECENT_PUBLISHES_LIMIT = 50
      # ActiveJob serializes the job class and the queue name ahead of the arguments.
      JOB_HEADER_BYTES = 400

      attr_reader :connection, :channel, :exchange

      def initialize(publish_connection: nil, connection: nil, exchange: nil, exchange_options: {}, **options)
        @mutex = Monitor.new # reentrant: PublisherConfirms#publish_batch calls #publish inside it

        @exchange_name = exchange
        @exchange_options = exchange_options
        @options = options

        # Arguments are compatible with Sneakers::CONFIG and if connection given publisher will use it.
        # But using of same connection for publishing & consumers could cause problems.
        # https://www.cloudamqp.com/blog/2017-12-29-part1-rabbitmq-best-practice.html#separate-connections-for-publisher-and-consumer
        # Therefore, publish_connection allows to explicitly make publishers use different connection
        if publish_connection.respond_to?(:call)
          # Called on the first publish, so each publisher gets its own connection.
          @publish_connection_builder = publish_connection
        else
          @connection = publish_connection || connection
        end
      end

      def publish(message, message_options = {})
        @mutex.synchronize do
          @message = message
          @message_options = message_options

          run_callbacks(:publish) do
            with_errors_handling do
              ensure_connection!
              remember_publish(message)
              exchange.publish(message, message_options.dup) # Bunny modifies message options
            end
          end
        ensure
          @message = @message_options = nil
        end
      end

      def close
        connection&.close
      end

      alias stop close

      private

      attr_reader :message, :message_options

      delegate :logger, to: :connection

      def ensure_connection!
        @connection ||= build_connection

        connection.start if should_start_connection?

        wait_until_connection_ready

        @channel ||= open_channel
        @exchange ||= build_exchange
      end

      def reset_exchange!
        ensure_connection!
        @channel = open_channel
        @exchange = build_exchange
      end

      # Each channel gets its own list of recent publishes, so that a late on_error call cannot match
      # a message that went to a newer channel.
      def open_channel
        publishes = @recent_publishes = []

        connection.create_channel.tap do |new_channel|
          new_channel.on_error do |_channel, close|
            notify_publish_rejected(reason: close.reply_text, reply_code: close.reply_code, publishes: publishes)
          end
        end
      end

      # Runs before the publish, because on_error can run on another thread before the publish returns.
      # Keeps the start of the message only: messages can be large.
      def remember_publish(message)
        return if AdvancedSneakersActiveJob.config.on_publish_rejected.nil?

        @recent_publishes << { bytes: message.bytesize, header: message.byteslice(0, JOB_HEADER_BYTES) }
        forget_smallest_publish if @recent_publishes.size > RECENT_PUBLISHES_LIMIT
      end

      # A message over the size limit is larger than all accepted ones, so it stays in the list however
      # many publishes follow it. Of equal sizes the newest goes, because the first one closed the channel.
      def forget_smallest_publish
        index = @recent_publishes.each_index.min_by { |i| [@recent_publishes[i][:bytes], -i] }
        @recent_publishes.delete_at(index)
      end

      # Bunny gives the reason of a channel close in one of two places. Bunny 3.6 passes a size rejection
      # to on_error and leaves it out of this error. It puts all other reasons in this error, and
      # Bunny 2.24 puts the size rejection here too.
      def report_closed_channel(error)
        return if @reported_channel.equal?(channel)

        reason = error.message[/server-reported channel error: (.+)/m, 1]
        return if reason.nil?

        @reported_channel = channel
        notify_publish_rejected(
          reason: reason,
          reply_code: CHANNEL_ERROR_CODES[reason[/\A[A-Z_]+/]],
          publishes: @recent_publishes
        )
      end

      # The callable runs on its own thread: the caller can hold the publish lock, or can be the reader
      # thread of the connection (on_error before Bunny 3.1).
      def notify_publish_rejected(reason:, reply_code:, publishes:)
        callable = AdvancedSneakersActiveJob.config.on_publish_rejected
        return if callable.nil?

        header = rejected_job_header(reason, publishes)
        job_class = header && header[/"job_class":"([^"]+)"/, 1]
        queue_name = header && header[/"queue_name":"([^"]+)"/, 1]

        Thread.new do
          callable.call(reason: reason, reply_code: reply_code, job_class: job_class, queue_name: queue_name)
        rescue StandardError => e
          logger.error { "AdvancedSneakersActiveJob: on_publish_rejected raised #{e.class}: #{e.message}" }
        end
      rescue ThreadError => e # the process is at its thread limit
        logger.error { "AdvancedSneakersActiveJob: on_publish_rejected was not called for #{reason}: #{e.message}" }
      end

      # Only a size rejection identifies the message. The first match is the one that closed the channel.
      def rejected_job_header(reason, publishes)
        bytes = reason[/message size (\d+)/, 1]&.to_i
        return if bytes.nil?

        publish = publishes.dup.find { |recent| recent[:bytes] == bytes }
        publish && publish[:header].dup.force_encoding(Encoding::UTF_8).scrub
      end

      def wait_until_connection_ready
        Timeout.timeout(recovery_timeout * 2) do
          loop do
            return if connection_open? || !connection.automatically_recover?

            sleep 0.01
          end
        end
      rescue Timeout::Error
        # Connection recovery takes too long, let the next interaction fail with error then.
      end

      def should_start_connection?
        connection.status == :not_connected || # Lazy connection initialization
          connection.closed?
      end

      def connection_can_recover?
        connection.automatically_recover? && connection.should_retry_recovery?
      end

      def connection_open?
        # Do not trust Bunny::Session#open? - it uses :connected & :connecting statuses as "open",
        # while connection is not actually ready to work.
        connection.instance_variable_get(:@status_mutex).synchronize do
          connection.status == :open && connection.transport.open?
        end
      end

      def recovery_timeout
        # 60 seconds is a default heartbeat timeout https://www.rabbitmq.com/heartbeats.html#heartbeats-timeout
        # Recommended timeout is 5-20 https://www.rabbitmq.com/heartbeats.html#false-positives
        heartbeat_timeout = [
          (connection.respond_to?(:heartbeat_timeout) ? connection.heartbeat_timeout : connection.heartbeat) || 60,
          5
        ].max

        # Using x2 of heartbeat timeout to get Bunny chance to detect connection failure & try to recover it
        heartbeat_timeout * 2
      end

      def build_connection
        return @publish_connection_builder.call if @publish_connection_builder

        Bunny.new(@options[:amqp] || ENV['RABBITMQ_URL'], @options)
      end

      def build_exchange
        return channel.default_exchange if @exchange_name.nil? || @exchange_name == ''

        channel.exchange(@exchange_name, @exchange_options)
      end

      def with_errors_handling
        yield
      rescue Bunny::ChannelAlreadyClosed => e
        report_closed_channel(e)
        retry if wait_until_channel_recovered

        reset_exchange!
        retry
      rescue *RETRIABLE_ERRORS => e
        raise unless connection_can_recover?

        logger.warn { e.inspect }
        retry
      end

      # Bunny 3.1 and later mark every channel of a connection as closed when they detect a
      # connection failure, and reopen the channels that are still registered with the session
      # during the recovery. Wait for that, and do not open a new channel: Bunny keeps the old
      # channel registered and reopens it on each later recovery, so each recovery during a
      # publish would add one channel to the connection.
      #
      # Returns false, and the caller opens a new channel as before, when:
      # - the broker closed the channel (Bunny unregisters it and does not reopen it),
      # - the connection does not recover (also for subclasses that fail fast with
      #   connection_can_recover? = false),
      # - the recovery ends and the channel is still closed, or
      # - the wait passes the same limit as #wait_until_connection_ready.
      # Bunny 2.x does not mark channels as closed during a recovery, so with Bunny 2.x only the
      # first case occurs.
      def wait_until_channel_recovered
        return false if channel.nil? || !connection_can_recover?
        return false if !connection.find_channel(channel.id).equal?(channel)

        Timeout.timeout(recovery_timeout * 2) do
          sleep 0.01 while channel.closed? && connection.recovering_from_network_failure?
        end

        !channel.closed?
      rescue Timeout::Error
        false
      end
    end
  end
end

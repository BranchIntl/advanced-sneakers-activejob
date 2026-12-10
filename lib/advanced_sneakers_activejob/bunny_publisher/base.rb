# frozen_string_literal: true

# Vendored from bunny-publisher 0.2.0, Copyright (c) 2020 Rustam Sharshenov, MIT licence
# (see LICENSE.txt in this directory). Changed: the module namespace, #with_errors_handling
# waits for Bunny to reopen a channel that a connection recovery closed (#wait_until_channel_recovered),
# the publish lock is a Monitor, so that PublisherConfirms#publish_batch can call #publish while it
# holds the lock, publish_connection can be a callable that builds the publisher's own connection, and
# a publish call returns or raises Timeout::Error in one time limit, which also covers the wait for the lock
# (#publish_time_left) and caps the connect and handshake waits of Bunny (#start_connection).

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
        # The broker refuses connection.open while its vhost starts, for example after a restart.
        # When Bunny uses all its recovery attempts on this error, it closes the connection, and
        # #wait_until_connection_ready opens it again.
        Bunny::NotAllowedError,
        Bunny::TCPConnectionFailed,
        Timeout::Error # can be raised by Bunny::Channel#with_continuation_timeout
      ].freeze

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
        called_at = monotonic_now
        enter_publish_lock(called_at)

        begin
          @called_at = called_at
          @message = message
          @message_options = message_options

          run_callbacks(:publish) do
            with_errors_handling do
              ensure_connection!
              exchange.publish(message, message_options.dup) # Bunny modifies message options
            end
          end
        ensure
          @message = @message_options = @called_at = nil
          @mutex.exit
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

        wait_until_connection_ready

        @channel ||= connection.create_channel
        @exchange ||= build_exchange
      end

      def reset_exchange!
        ensure_connection!
        @channel = connection.create_channel
        @exchange = build_exchange
      end

      # A thread that waits for the lock while another publish waits for a recovery must not wait
      # longer than its own limit. Before the first connection exists, the limit is not known.
      # ponytail: polls the lock; a condition variable wakes waiters sooner if the poll shows in latency.
      def enter_publish_lock(called_at)
        until @mutex.try_enter
          if connection && monotonic_now - called_at > recovery_timeout * 2
            raise Timeout::Error, "Publisher lock not free in #{recovery_timeout * 2} seconds"
          end

          sleep 0.001
        end
      end

      # Opens the connection when Bunny does not: on the first publish, after a manual close, and
      # when Bunny stopped its recovery with a closed connection.
      def wait_until_connection_ready
        loop do
          if should_start_connection? && !connection.recovering_from_network_failure?
            raise_publish_timeout if publish_deadline_passed?

            start_connection
          end
          return if connection_open? || !connection.automatically_recover?

          raise_publish_timeout if publish_deadline_passed?

          sleep [0.01, publish_time_left].min
        end
      end

      # Bunny::Session#start waits up to its connect timeout and its read timeout (30 seconds each by
      # default) for each step, so one start could run past the publish limit. Cap them at the time left.
      # ponytail: caps each wait, not their sum, and only for the first host: when Bunny goes on to the
      # next host, it makes a new transport with the configured timeouts.
      def start_connection
        transport = connection.transport
        connect_timeout = transport.connect_timeout
        read_timeout = transport.read_timeout
        time_left = publish_time_left
        started = false

        transport.instance_variable_set(:@connect_timeout, [connect_timeout, time_left].compact.min)
        transport.read_timeout = [read_timeout, time_left].compact.min
        connection.start
        started = true
      ensure
        transport&.instance_variable_set(:@connect_timeout, connect_timeout)
        # After a successful start, Bunny has set the read timeout from the heartbeat.
        transport.read_timeout = read_timeout if transport && !started
      end

      def raise_publish_timeout
        raise Timeout::Error, "RabbitMQ connection did not recover in #{recovery_timeout * 2} seconds"
      end

      # Every wait and retry of one publish call shares this limit, so they cannot add up. The limit
      # starts when #publish is called, before the wait for the lock.
      def publish_time_left
        @publish_deadline ||= (@called_at || monotonic_now) + (recovery_timeout * 2)
        @publish_deadline - monotonic_now
      end

      def publish_deadline_passed?
        publish_time_left <= 0
      end

      def monotonic_now
        Process.clock_gettime(Process::CLOCK_MONOTONIC)
      end

      def should_start_connection?
        # :not_connected also follows a failed Bunny::Session#start, in a recovery too.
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
        @publish_deadline = nil

        begin
          yield
        rescue Bunny::ChannelAlreadyClosed
          retry if wait_until_channel_recovered

          reset_exchange!
          retry
        rescue *RETRIABLE_ERRORS => e
          # Not #connection_can_recover?: when Bunny gives up its recovery, #wait_until_connection_ready
          # opens the connection again.
          raise if connection.nil? || !connection.automatically_recover?
          raise_publish_timeout if publish_deadline_passed?

          logger.warn { e.inspect }
          # Bunny::Session#start of #wait_until_connection_ready failed: pause as Bunny does between recovery attempts.
          unless connection_open? || connection.recovering_from_network_failure?
            sleep [connection.network_recovery_interval, publish_time_left].min
          end
          retry
        end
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
      # - the publish passes its limit (#publish_deadline_passed?).
      # Bunny 2.x does not mark channels as closed during a recovery, so with Bunny 2.x only the
      # first case occurs.
      def wait_until_channel_recovered
        return false if channel.nil? || !connection_can_recover?
        return false if !connection.find_channel(channel.id).equal?(channel)

        sleep 0.01 while channel.closed? && connection.recovering_from_network_failure? && !publish_deadline_passed?

        !channel.closed?
      end
    end
  end
end

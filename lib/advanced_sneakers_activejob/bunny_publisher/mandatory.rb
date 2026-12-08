# frozen_string_literal: true

# Vendored from bunny-publisher 0.2.0, Copyright (c) 2020 Rustam Sharshenov, MIT licence
# (see LICENSE.txt in this directory). Changed: the module namespace, and at exit the publisher waits for every
# returned message that the broker sent before the exit (#wait_for_unrouted_messages_processing), but does not
# wait for a reply from a blocked broker, and logs that messages may be lost.

module AdvancedSneakersActiveJob
  module BunnyPublisher
    # Enforces mandatory option for message publishing.
    # Catches returned message if they are not routed.
    # Creates queue/binding before re-publishing the same message again.
    # This publisher DUPLICATES the connection for re-publishing messages!
    module Mandatory
      extend ActiveSupport::Concern

      included do
        define_callbacks :republish
      end

      module ClassMethods
        attr_reader :on_message_return_callback

        def before_republish(*filters, &blk)
          set_callback(:republish, :before, *filters, &blk)
        end

        def around_republish(*filters, &blk)
          set_callback(:republish, :around, *filters, &blk)
        end

        def after_republish(*filters, &blk)
          set_callback(:republish, :after, *filters, &blk)
        end

        def on_message_return(method_or_proc)
          unless method_or_proc.is_a?(Proc) || method_or_proc.is_a?(Symbol)
            raise ArgumentError, "Method or Proc expected, #{method_or_proc.class} given"
          end

          @on_message_return_callback = method_or_proc
        end
      end

      attr_reader :queue_name, :queue_options

      def initialize(queue: nil, queue_options: {}, timeout_at_exit: 5, **options)
        super(**options)

        @queue_name = queue
        @queue_options = queue_options
        @returned_messages = ::Queue.new # ruby queue, not Bunny's one

        at_exit { wait_for_unrouted_messages_processing(timeout: timeout_at_exit) }
      end

      def publish(message, options = {})
        super(message, options.merge(mandatory: true))
      end

      def declare_republish_queue
        name = queue_name || message_options[:routing_key]

        ensure_can_create_queue!(name)

        channel.queue(name, queue_options)
      end

      def declare_republish_queue_binding(queue)
        routing_key = message_options[:routing_key] || queue_name

        queue.bind(exchange, routing_key: routing_key)
      end

      private

      attr_reader :returned_messages

      def ensure_connection!
        super

        configure_exchange_to_process_returns unless @on_return_set
      end

      def reset_exchange!
        super
        configure_exchange_to_process_returns
      end

      def configure_exchange_to_process_returns
        case (callback = self.class.on_message_return_callback)
        when nil
          exchange.on_return { |*attrs| on_message_return(*attrs) }
        when Proc
          exchange.on_return { |*attrs| callback.call(*attrs) }
        when Symbol
          exchange.on_return { |*attrs| send(callback, *attrs) }
        end

        @on_return_set = true
      end

      # `on_return` is called within a frameset of amqp connection.
      # Any interaction within the same connection leads to error.
      # This is why we process the returned message in a separate thread.
      # https://github.com/ruby-amqp/bunny/blob/7fb05abf36637557f75a69790be78f9cc1cea807/lib/bunny/session.rb#L683
      def on_message_return(return_info, properties, message)
        message_options = properties.to_h.merge(routing_key: return_info.routing_key).compact

        if return_info.reply_text == 'NO_ROUTE'
          returned_messages << [message, message_options]

          Thread.new { process_returned_message }.tap do |thread|
            thread.abort_on_exception = false
            thread.report_on_exception = true
          end
        else
          # Do not raise error here!
          # The best we can do here is to log to STDERR
          warn 'BunnyPublisher::UnsupportedReplyText: '\
               'Broker has returned the message with reply_text other than NO_ROUTE '\
               "#{[return_info, properties, message]}"
        end
      end

      def process_returned_message
        @mutex.synchronize do
          @unrouted_message_processing = true
          @message, @message_options = returned_messages.pop

          run_callbacks(:republish) do
            with_errors_handling do
              ensure_connection!
              setup_queue_for_republish
              exchange.publish(message, message_options.merge(mandatory: true))
            end
          end
        ensure
          @message = @message_options = nil
          @unrouted_message_processing = false
        end
      end

      def setup_queue_for_republish
        queue = declare_republish_queue

        # default exchange already has bindings with queues, but routing key is required
        if exchange.name == ''
          message_options[:routing_key] = queue.name
        else
          declare_republish_queue_binding(queue)
        end

        channel.deregister_queue(queue) # we are not going to work with this queue in this channel
      end

      def wait_for_unrouted_messages_processing(timeout:)
        return if channel.nil?

        # RabbitMQ blocks a connection only after it publishes during a resource alarm, and then does
        # not read from it. The messages of that publish are lost when the process exits.
        return warn_unrouted_messages_lost if connection.blocked?

        Timeout.timeout(timeout) do
          # The broker keeps frame order on a channel, so when this synchronous call returns,
          # Bunny has already passed every basic.return of an earlier publish to #on_message_return.
          # basic.qos has no effect on a channel that only publishes.
          @mutex.synchronize { channel.basic_qos(1) if channel.open? }

          # A returned message stays in the queue until its thread sets the flag, so one of the two
          # conditions holds until the message is published again.
          return if unrouted_messages_processed?

          logger.warn { "Waiting up to #{timeout} seconds for unrouted messages handling" }

          sleep 0.01 until unrouted_messages_processed?
        end
      rescue Timeout::Error, Bunny::Exception
        # The broker can block the connection after the check above, while basic.qos waits.
        warn_unrouted_messages_lost if connection.blocked? || !unrouted_messages_processed?
      end

      def warn_unrouted_messages_lost
        logger.warn { 'Some unrouted messages are lost on process exit!' }
      end

      def unrouted_messages_processed?
        returned_messages.empty? && !@unrouted_message_processing
      end

      def ensure_can_create_queue!(name)
        return if name.present?

        raise BunnyPublisher::CannotCreateQueue, message: message,
                                                 message_options: message_options
      end
    end
  end
end

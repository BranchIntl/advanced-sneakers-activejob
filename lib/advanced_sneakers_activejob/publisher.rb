# frozen_string_literal: true

module AdvancedSneakersActiveJob
  class Publisher < ::AdvancedSneakersActiveJob::BunnyPublisher::Base
    include ::AdvancedSneakersActiveJob::BunnyPublisher::Mandatory
    include ::AdvancedSneakersActiveJob::PublisherConfirms

    before_publish :log_message

    delegate :logger, to: :'::ActiveJob::Base'

    delegate :handle_unrouted_messages,
             to: :'AdvancedSneakersActiveJob.config',
             prefix: :config

    # OVERRIDE of BunnyPublisher::Mandatory#declare_republish_queue_binding.
    #
    # The parent hook (bunny-publisher 0.2.0 mandatory.rb) is called with the
    # freshly-declared republish queue and binds it to the publish exchange
    # (`activejob`) ONLY. Queues minted this way are reachable for immediate
    # jobs but NOT for leveled delayed jobs, violating the leveled invariant
    # "reachable for immediate => reachable for delayed".
    #
    # We chain `super` (preserving the activejob bind) and then idempotently
    # declare delay.delivery.x (topic, durable) and bind this queue to it with
    # routing key "#.<queue_name>" — matching LeveledDelayedPublisher's
    # destination binding contract, so an auto-created queue is immediately
    # reachable for leveled delayed delivery too.
    #
    # Dedicated short-lived connection, never the publish connection: a broker
    # refusal (403 access_refused, 404 not_found, 406 precondition_failed)
    # closes the channel that issued it. On the publish channel that close would
    # make the republish raise ChannelAlreadyClosed, and with_errors_handling
    # would rerun the whole setup forever while holding @mutex. On any other
    # channel of the shared session, Bunny's reader thread needs the session
    # channel lock to handle the close, and Session#create_channel holds that
    # lock while it waits for channel.open-ok. If another thread (a consumer, a
    # publisher retry) opens a channel at that moment, both wait for the
    # continuation timeout, Bunny's channel state no longer matches the
    # broker's, and the broker closes the whole connection with 504
    # channel_error.
    #
    # Failure posture (same as BEP-9889): the extra bind must never fail
    # the republish. Rescue any broker error, log at error level (naming the
    # queue + exchange), and continue — the activejob bind from `super` already
    # makes the message deliverable for immediate jobs.
    def declare_republish_queue_binding(queue)
      super

      bind_queue_to_delivery_exchange(queue)
    end

    private

    def bind_queue_to_delivery_exchange(queue)
      delivery_exchange_name = ::AdvancedSneakersActiveJob::LeveledDelayedPublisher::DELIVERY_EXCHANGE

      bind_connection = start_bind_connection
      begin
        bind_channel = bind_connection.create_channel
        bind_channel.topic(delivery_exchange_name, durable: true)
        bind_channel.queue_bind(queue.name, delivery_exchange_name, routing_key: "#.#{queue.name}")
      ensure
        bind_connection.close
      end
    rescue StandardError => e
      logger.error do
        "AdvancedSneakersActiveJob::Publisher: failed to bind auto-created queue [#{queue.name}] " \
        "to delivery exchange [#{::AdvancedSneakersActiveJob::LeveledDelayedPublisher::DELIVERY_EXCHANGE}] " \
        "(#{e.class}: #{e.message}); queue remains reachable for immediate jobs but NOT for leveled " \
        'delayed jobs until the binding is created.'
      end
    end

    # Bunny has no public reader for the session settings; @opts holds the
    # hosts, credentials, vhost and TLS settings of the shared session.
    # One connection per unroutable publish is cheap because the republish flow
    # is rare. Keep one dedicated connection if bursts of unroutable publishes
    # make the handshakes matter.
    def start_bind_connection
      ::Bunny.new(
        connection.instance_variable_get(:@opts).merge(
          automatically_recover: false, automatic_recovery: false, session_error_handler: Thread.current
        )
      ).start
    end

    def log_message
      logger.debug do
        "Publishing <#{message}> to [#{@exchange_name}] with routing_key [#{message_options[:routing_key]}]"
      end
    end

    def on_message_return(return_info, properties, message)
      if config_handle_unrouted_messages
        super
      else
        logger.warn do
          "Message is not routed! #{{ message: message, return_info: return_info, properties: properties }}"
        end
      end
    end
  end
end

# frozen_string_literal: true

# Vendored from bunny-publisher 0.2.0, Copyright (c) 2020 Rustam Sharshenov, MIT licence
# (see LICENSE.txt in this directory). Changed: the module namespace.

module AdvancedSneakersActiveJob
  module BunnyPublisher
    class ReturnedMessageError < StandardError; end

    class CannotCreateQueue < ReturnedMessageError
      def to_s
        [
          'Can not create queue for re-publishing. Set queue_name, routing_key, ' \
          'or override BunnyPublisher::Mandatory#declare_republish_queue',
          super
        ].join(' ')
      end
    end
  end
end

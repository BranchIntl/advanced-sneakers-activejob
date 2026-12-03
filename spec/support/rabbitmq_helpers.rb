# frozen_string_literal: true

require 'rabbitmq/http/client'

module RabbitmqHelpers
  class HttpApi
    attr_reader :client, :vhost

    def initialize(amqp: ENV.fetch('RABBITMQ_URL'), port: ENV.fetch('RABBITMQ_HTTP_PORT', 15_672).to_i, scheme: ENV.fetch('RABBITMQ_HTTP_SCHEME', 'http'))
      uri = URI(amqp)
      @vhost = uri.path[%r{/([^/]+)}, 1]

      raise ArgumentError, 'Default vhost is not supported for tests' if vhost.blank?

      uri.scheme = scheme
      uri.port = port
      uri.path = '/'

      @client = RabbitMQ::HTTP::Client.new(uri.to_s)
    end

    def reset_vhost
      delete_vhost
      create_vhost
    end

    # RabbitMQ 4.x reports its default `x-queue-type: classic` as a queue argument; 3.x does not.
    def queues(columns: %w[name passive durable exclusive auto_delete arguments])
      client.list_queues(vhost, columns: columns.join(',')).each do |queue|
        queue['arguments']&.delete('x-queue-type') if queue.dig('arguments', 'x-queue-type') == 'classic'
      end
    end

    def messages(queue, ackmode: 'ack_requeue_true', count: 1, encoding: 'auto')
      client.get_messages(vhost, queue, ackmode: ackmode, count: count, encoding: encoding)
    end

    def bindings(queue:, exchange: 'sneakers')
      client.list_bindings_between_queue_and_exchange(vhost, queue, exchange)
    end

    # A user with full permissions on the test vhost. Connections of this user can be closed at once
    # through the HTTP API; connections listed by name appear there only after the next stats emission.
    def create_user(name, password:)
      client.update_user(name, password: password, tags: '')
      client.update_permissions_of(vhost, name, configure: '.*', write: '.*', read: '.*')
    end

    def delete_user(name)
      client.delete_user(name)
    rescue Faraday::ResourceNotFound
      # it is normal
    end

    # Closes every connection of this user, like a broker restart or a network failure would.
    def close_user_connections(name)
      client.connection.delete("connections/username/#{URI.encode_www_form_component(name)}")
    end

    private

    def create_vhost
      client.create_vhost(vhost)
    end

    def delete_vhost
      client.delete_vhost(vhost)
    rescue Faraday::ResourceNotFound
      # it is normal
    end
  end

  class << self
    def http_api
      @http_api ||= HttpApi.new
    end
  end

  delegate :reset_vhost, :queues, :messages, :bindings, :create_user, :delete_user, :close_user_connections, to: :'RabbitmqHelpers.http_api', prefix: :rabbitmq
end

RSpec.configure do |config|
  config.include RabbitmqHelpers, :rabbitmq
  config.before(:each, :rabbitmq) { rabbitmq_reset_vhost }
end

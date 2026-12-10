# frozen_string_literal: true

require 'logger'
require 'securerandom'

# While a vhost starts, for example after a broker restart, the broker refuses connection.open with
# 530 NOT_ALLOWED. When the connection has a limit of recovery attempts, Bunny uses them all, closes
# the connection and stops. The spec makes the same refusal: it removes the permissions of the user
# and closes its connection.
describe 'Publisher when the broker refuses the connection', :rabbitmq do
  let(:user) { "connection-refused-spec-#{SecureRandom.hex(4)}" }
  let(:password) { SecureRandom.hex(8) }
  let(:queue_name) { 'connection_refused_spec' }
  let(:http_api) { RabbitmqHelpers.http_api }
  let(:admin_connection) { Bunny.new(ENV.fetch('RABBITMQ_URL'), logger: Logger.new(IO::NULL)).start }
  let(:admin_channel) { admin_connection.create_channel }

  let(:session) do
    url = URI(ENV.fetch('RABBITMQ_URL'))
    url.user = user
    url.password = password

    Bunny.new(url.to_s, network_recovery_interval: 0.2, recovery_attempts: 2, logger: Logger.new(IO::NULL))
  end

  let(:publisher) { AdvancedSneakersActiveJob::Publisher.new(connection: session, exchange: '') }

  before do
    rabbitmq_create_user(user, password: password)
    admin_channel.queue(queue_name, durable: true).purge
    allow(publisher).to receive(:logger).and_return(Logger.new(IO::NULL))
    session.start
    publisher.publish('before', routing_key: queue_name)
  end

  after do
    session.close if session.open?
    admin_channel.queue_delete(queue_name)
    admin_connection.close
    rabbitmq_delete_user(user)
  end

  it 'opens the connection again when the broker accepts it, and does not lose the message' do
    http_api.client.clear_permissions_of(http_api.vhost, user)
    rabbitmq_close_user_connections(user)

    deadline = Process.clock_gettime(Process::CLOCK_MONOTONIC) + 10
    sleep 0.05 until (session.closed? && !session.recovering_from_network_failure?) ||
                     Process.clock_gettime(Process::CLOCK_MONOTONIC) > deadline
    expect(session).to be_closed

    restore = Thread.new do
      sleep 1
      http_api.client.update_permissions_of(http_api.vhost, user, configure: '.*', write: '.*', read: '.*')
    end

    # The read below uses another connection. Without a confirm, it can reach the queue before the message.
    allow(publisher).to receive(:publisher_confirms?).and_return(true)
    publisher.publish('after', routing_key: queue_name)
    restore.join

    payloads = Array.new(2) { admin_channel.basic_get(queue_name, manual_ack: false)[2] }
    expect(payloads).to eq(%w[before after])
  end
end

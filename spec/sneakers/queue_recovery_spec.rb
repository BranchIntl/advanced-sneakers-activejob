# frozen_string_literal: true

require 'logger'
require 'securerandom'

describe 'Sneakers::Queue patch after a connection recovery', :rabbitmq do
  let(:user) { "queue-recovery-spec-#{SecureRandom.hex(4)}" }
  let(:password) { SecureRandom.hex(8) }
  let(:bunny_log) { StringIO.new }
  let(:recoveries) { Queue.new }
  let(:connection) do
    url = URI(ENV.fetch('RABBITMQ_URL'))
    url.user = user
    url.password = password
    Bunny.new(url.to_s, network_recovery_interval: 0.2, logger: Logger.new(bunny_log, level: :warn))
  end
  let(:admin_connection) { Bunny.new(ENV.fetch('RABBITMQ_URL'), logger: Logger.new(IO::NULL)).start }
  let(:worker) { double('worker', opts: { handler: AdvancedSneakersActiveJob::Handler }) }
  let(:delivery_exchange) { AdvancedSneakersActiveJob::LeveledDelayedPublisher::DELIVERY_EXCHANGE }

  def recover_connection
    rabbitmq_close_user_connections(user)

    deadline = Process.clock_gettime(Process::CLOCK_MONOTONIC) + 20
    sleep 0.05 while recoveries.empty? && Process.clock_gettime(Process::CLOCK_MONOTONIC) < deadline
    raise 'Timed out waiting for the connection recovery' if recoveries.empty?
  end

  def delivery_routing_keys = rabbitmq_bindings(queue: 'queue_recovery', exchange: delivery_exchange).map(&:routing_key)

  before do
    rabbitmq_create_user(user, password: password)
    connection.after_recovery_completed { recoveries << true }
    connection.start
    Sneakers::Queue.new('queue_recovery', AdvancedSneakersActiveJob.config.sneakers.merge(connection: connection)).subscribe(worker)
  end

  after do
    connection.close if connection.open?
    admin_connection.close
    rabbitmq_delete_user(user)
  end

  it 'recovers the delay.delivery.x topology without errors' do
    recover_connection

    expect(bunny_log.string.lines.grep(/Caught an exception while recovering/)).to eq([])
    expect(delivery_routing_keys).to eq(['#.queue_recovery'])
  end

  it 'binds the queue to delay.delivery.x again when the broker lost the binding' do
    admin_connection.create_channel.queue_unbind('queue_recovery', delivery_exchange, routing_key: '#.queue_recovery')

    recover_connection

    expect(delivery_routing_keys).to eq(['#.queue_recovery'])
  end
end

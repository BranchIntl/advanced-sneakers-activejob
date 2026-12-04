# frozen_string_literal: true

require 'logger'
require 'securerandom'

describe 'Topology that the gem declares on short-lived channels', :rabbitmq do
  let(:user) { "topology-recovery-spec-#{SecureRandom.hex(4)}" }
  let(:password) { SecureRandom.hex(8) }
  let(:bunny_log) { StringIO.new }
  let(:recoveries) { Queue.new }
  let(:session) do
    url = URI(ENV.fetch('RABBITMQ_URL'))
    url.user = user
    url.password = password
    Bunny.new(url.to_s, network_recovery_interval: 0.2, logger: Logger.new(bunny_log, level: :warn))
  end
  let(:admin_connection) { Bunny.new(ENV.fetch('RABBITMQ_URL'), logger: Logger.new(IO::NULL)).start }
  let(:admin_channel) { admin_connection.create_channel }

  def recover_session
    rabbitmq_close_user_connections(user)

    deadline = Process.clock_gettime(Process::CLOCK_MONOTONIC) + 20
    sleep 0.05 while recoveries.empty? && Process.clock_gettime(Process::CLOCK_MONOTONIC) < deadline
    raise 'Timed out waiting for the connection recovery' if recoveries.empty?
  end

  def recovery_errors = bunny_log.string.lines.grep(/Caught an exception while recovering/)

  before do
    rabbitmq_create_user(user, password: password)
    session.after_recovery_completed { recoveries << true }
    session.start
  end

  after do
    session.close if session.open?
    admin_connection.close
    rabbitmq_delete_user(user)
  end

  describe 'the delay.delivery.x binding of a consumer queue' do
    let(:worker) { double('worker', opts: { handler: AdvancedSneakersActiveJob::Handler }) }

    it 'is not replayed on the closed bind channel after a connection recovery' do
      Sneakers::Queue.new('topology_recovery', AdvancedSneakersActiveJob.config.sneakers.merge(connection: session)).subscribe(worker)

      recover_session

      expect(recovery_errors).to eq([])
      expect(rabbitmq_bindings(queue: 'topology_recovery', exchange: 'delay.delivery.x').map(&:routing_key)).to eq(['#.topology_recovery'])
    end
  end

  describe 'a queue that the publisher creates for an unrouted message' do
    let(:publisher) do
      AdvancedSneakersActiveJob::Publisher.new(
        exchange: 'activejob', exchange_options: { type: 'direct', durable: true }, connection: session
      )
    end

    before { allow(publisher).to receive(:logger).and_return(Logger.new(IO::NULL)) }

    it 'is not declared again by a connection recovery after the queue is deleted' do
      publisher.publish('message', routing_key: 'topology_recovery_unrouted')
      # The republished message arrives after the publisher finished with the queue.
      deadline = Process.clock_gettime(Process::CLOCK_MONOTONIC) + 10
      sleep 0.05 until rabbitmq_queues(columns: %w[name messages]).any? { |queue| queue.name == 'topology_recovery_unrouted' && queue.messages.to_i.positive? } ||
                       Process.clock_gettime(Process::CLOCK_MONOTONIC) > deadline
      admin_channel.queue_delete('topology_recovery_unrouted')

      recover_session

      expect(admin_connection.queue_exists?('topology_recovery_unrouted')).to be(false)
    end
  end
end

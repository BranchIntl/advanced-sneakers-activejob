# frozen_string_literal: true

require 'active_job' # the delayed queue name reads ActiveJob::Base.queue_name_prefix

describe AdvancedSneakersActiveJob::DelayedPublisher, :rabbitmq do
  let(:connection) { Bunny.new(ENV.fetch('RABBITMQ_URL'), logger: Logger.new(IO::NULL)).start }
  let(:publisher) { described_class.new(exchange: 'activejob', connection: connection) }
  let(:registry) { connection.topology_registry }

  before do
    allow(publisher).to receive(:logger).and_return(Logger.new(IO::NULL))
    allow(AdvancedSneakersActiveJob.config).to receive(:handle_unrouted_messages).and_return(true)
  end

  after { connection.close }

  it 'does not keep the delayed queue in the connection topology after publish' do
    skip 'Bunny < 3 does not record topology on the connection' unless connection.respond_to?(:topology_registry)

    publisher.publish('payload', routing_key: 'orders', headers: { 'delay' => 300 })

    # The republish runs on a background thread and publishes only after the queue setup is done.
    Timeout.timeout(5) { sleep 0.05 until connection.queue_exists?('delayed:300') && rabbitmq_messages('delayed:300').any? }

    expect(registry.queues).not_to have_key('delayed:300')
    expect(registry.queue_bindings.map(&:destination)).not_to include('delayed:300')
  end
end

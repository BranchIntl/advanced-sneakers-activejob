# frozen_string_literal: true

describe AdvancedSneakersActiveJob::Configuration, '.publisher_config' do
  # Bunny.new does not connect, so these examples need no broker.
  consumer_connection = Bunny.new('amqp://guest:guest@consumers.example/consumers')
  shared_connection = Bunny.new('amqp://guest:guest@publishers.example/publishers')

  let(:publishers) do
    config = AdvancedSneakersActiveJob.config.publisher_config
    [AdvancedSneakersActiveJob::Publisher.new(**config), AdvancedSneakersActiveJob::DelayedPublisher.new(**config)]
  end

  context 'when publish_connection is nil',
          with_config: { sneakers: { connection: consumer_connection }, publish_connection: nil } do
    it 'makes publishers use the consumer connection' do
      expect(publishers.map(&:connection)).to all(be(consumer_connection))
    end
  end

  context 'when publish_connection is a Bunny::Session',
          with_config: { sneakers: { connection: consumer_connection }, publish_connection: shared_connection } do
    it 'makes all publishers share it' do
      expect(publishers.map(&:connection)).to all(be(shared_connection))
    end
  end

  context 'when publish_connection is a callable',
          with_config: {
            sneakers: { connection: consumer_connection },
            publish_connection: -> { Bunny.new('amqp://guest:guest@publishers.example/publishers') }
          } do
    it 'gives each publisher its own connection from the callable, on its first publish' do
      expect(publishers.map(&:connection)).to all(be_nil)

      connections = publishers.map { |publisher| publisher.send(:build_connection) }

      expect(connections.uniq(&:object_id).size).to eq(2)
      expect(connections.map(&:host)).to all(eq('publishers.example'))
    end
  end
end

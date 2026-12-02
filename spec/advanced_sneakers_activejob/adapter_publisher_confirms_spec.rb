# frozen_string_literal: true

require 'logger'
require 'active_job'
require 'active_job/queue_adapters'

describe ActiveJob::QueueAdapters::AdvancedSneakersAdapter do
  let(:publishers) do
    {
      publisher: AdvancedSneakersActiveJob::Publisher,
      delayed_publisher: AdvancedSneakersActiveJob::DelayedPublisher,
      leveled_delayed_publisher: AdvancedSneakersActiveJob::LeveledDelayedPublisher,
      confirming_publisher: AdvancedSneakersActiveJob::Publisher,
      confirming_delayed_publisher: AdvancedSneakersActiveJob::DelayedPublisher,
      confirming_leveled_delayed_publisher: AdvancedSneakersActiveJob::LeveledDelayedPublisher
    }.to_h { |name, klass| [name, instance_double(klass, name, publish: nil)] }
  end

  let(:job_class) do
    Class.new(ActiveJob::Base) do
      def self.name
        'ConfirmsSpecJob'
      end

      queue_as :orders
    end
  end

  let(:job) { job_class.new('payload') }

  around do |example|
    previous_logger = ActiveJob::Base.logger
    ActiveJob::Base.logger = Logger.new(IO::NULL)
    example.run
  ensure
    ActiveJob::Base.logger = previous_logger
  end

  before do
    publishers.each { |name, publisher| allow(AdvancedSneakersActiveJob).to receive(name).and_return(publisher) }
    allow(publishers[:leveled_delayed_publisher]).to receive(:max_delay).and_return(1000)
  end

  describe '.publisher_confirms?' do
    it 'is false by default' do
      expect(described_class.publisher_confirms?(job)).to be(false)
    end

    context 'with publisher_confirms set to true', with_config: { publisher_confirms: true } do
      it 'is true' do
        expect(described_class.publisher_confirms?(job)).to be(true)
      end
    end

    context 'with a callable', with_config: { publisher_confirms: ->(job) { job.arguments.first == 'confirm me' } } do
      it 'passes the job to the callable' do
        expect(described_class.publisher_confirms?(job_class.new('confirm me'))).to be(true)
        expect(described_class.publisher_confirms?(job)).to be(false)
      end
    end
  end

  describe '.enqueue' do
    it 'uses the publisher without confirms when the job does not opt in' do
      described_class.enqueue(job)

      expect(publishers[:publisher]).to have_received(:publish)
      expect(publishers[:confirming_publisher]).not_to have_received(:publish)
    end

    context 'when the job opts in', with_config: { publisher_confirms: true } do
      it 'uses the confirming publisher' do
        described_class.enqueue(job)

        expect(publishers[:confirming_publisher]).to have_received(:publish)
        expect(publishers[:publisher]).not_to have_received(:publish)
      end
    end
  end

  describe '.enqueue_at' do
    def enqueue_in(seconds)
      described_class.enqueue_at(job, Time.now.to_f + seconds)
    end

    context 'with legacy delayed delivery' do
      it 'uses the delayed publisher without confirms when the job does not opt in' do
        enqueue_in(60)

        expect(publishers[:delayed_publisher]).to have_received(:publish)
      end

      context 'when the job opts in', with_config: { publisher_confirms: true } do
        it 'uses the confirming delayed publisher' do
          enqueue_in(60)

          expect(publishers[:confirming_delayed_publisher]).to have_received(:publish)
          expect(publishers[:delayed_publisher]).not_to have_received(:publish)
        end
      end
    end

    context 'with leveled delayed delivery', with_config: { delayed_delivery: :leveled } do
      it 'uses the leveled publisher without confirms when the job does not opt in' do
        enqueue_in(60)

        expect(publishers[:leveled_delayed_publisher]).to have_received(:publish)
      end

      context 'when the job opts in', with_config: { delayed_delivery: :leveled, publisher_confirms: true } do
        it 'uses the confirming leveled publisher' do
          enqueue_in(60)

          expect(publishers[:confirming_leveled_delayed_publisher]).to have_received(:publish)
          expect(publishers[:leveled_delayed_publisher]).not_to have_received(:publish)
        end

        it 'keeps the overflow downgrade to legacy and uses the confirming legacy publisher' do
          enqueue_in(5000)

          expect(publishers[:confirming_delayed_publisher]).to have_received(:publish)
          expect(publishers[:confirming_leveled_delayed_publisher]).not_to have_received(:publish)
        end
      end
    end

    context 'when the delay is not positive and the job opts in', with_config: { publisher_confirms: true } do
      it 'publishes at once with the confirming publisher' do
        enqueue_in(-60)

        expect(publishers[:confirming_publisher]).to have_received(:publish)
      end
    end
  end
end

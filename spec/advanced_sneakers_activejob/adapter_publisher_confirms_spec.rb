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
    }.to_h { |name, klass| [name, instance_double(klass, name, publish: nil, publish_batch: nil)] }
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
    publishers.each do |name, publisher|
      allow(AdvancedSneakersActiveJob).to receive(name).and_return(publisher)
      # Like PublisherConfirms#publish_batch when every publish returned.
      allow(publisher).to receive(:publish_batch) { |messages| Array.new(messages.size) }
    end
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

    context 'when the job class sets publisher_confirms' do
      it 'uses the class setting instead of the config', with_config: { publisher_confirms: false } do
        job_class.publisher_confirms = true

        expect(described_class.publisher_confirms?(job)).to be(true)
      end

      it 'can turn confirms off for the class', with_config: { publisher_confirms: true } do
        job_class.publisher_confirms = false

        expect(described_class.publisher_confirms?(job)).to be(false)
      end

      it 'passes the job to a callable class setting' do
        job_class.publisher_confirms = ->(job) { job.arguments.first == 'confirm me' }

        expect(described_class.publisher_confirms?(job_class.new('confirm me'))).to be(true)
        expect(described_class.publisher_confirms?(job)).to be(false)
      end

      it 'does not change other job classes' do
        job_class.publisher_confirms = true

        expect(ActiveJob::Base.publisher_confirms).to be_nil
      end
    end
  end

  describe '.enqueue_all' do
    let(:other_job_class) do
      Class.new(ActiveJob::Base) do
        def self.name
          'OtherConfirmsSpecJob'
        end

        queue_as :reports
      end
    end

    let(:confirmed_jobs) { Array.new(3) { |index| job_class.new("confirmed #{index}") } }
    let(:other_jobs) { Array.new(2) { |index| other_job_class.new("other #{index}") } }
    let(:jobs) { [confirmed_jobs[0], other_jobs[0], confirmed_jobs[1], other_jobs[1], confirmed_jobs[2]] }

    before { job_class.publisher_confirms = true }

    def published_routing_keys(publisher)
      batches = []
      expect(publishers[publisher]).to have_received(:publish_batch) { |messages| batches << messages.map { |_message, options| options[:routing_key] } }
      batches
    end

    it 'gives each publisher its jobs as one batch, and marks every job as enqueued' do
      expect(described_class.enqueue_all(jobs)).to eq(5)

      expect(published_routing_keys(:confirming_publisher)).to eq([%w[orders orders orders]])
      expect(published_routing_keys(:publisher)).to eq([%w[reports reports]])
      expect(jobs).to all(be_successfully_enqueued)
      expect(publishers[:confirming_publisher]).not_to have_received(:publish)
    end

    it 'sends a scheduled job to the delayed publisher with its delay' do
      scheduled = job_class.new('later').set(wait: 60)
      described_class.enqueue_all([scheduled])

      expect(publishers[:confirming_delayed_publisher]).to have_received(:publish_batch) do |messages|
        expect(messages.first.last[:headers]).to eq('delay' => 60)
      end
    end

    it 'is used by ActiveJob.perform_all_later' do
      job_class.queue_adapter = described_class.new
      other_job_class.queue_adapter = job_class.queue_adapter

      ActiveJob.perform_all_later(jobs)

      expect(published_routing_keys(:confirming_publisher)).to eq([%w[orders orders orders]])
      expect(jobs).to all(be_successfully_enqueued)
    end

    context 'when the broker does not confirm some jobs' do
      let(:not_confirmed) { AdvancedSneakersActiveJob::PublishNotConfirmed.new('broker did not confirm') }

      before do
        allow(publishers[:confirming_publisher]).to receive(:publish_batch).and_return([nil, not_confirmed, nil])
      end

      it 'marks each job, then raises PublishNotConfirmed with the jobs that were not confirmed' do
        expect { described_class.enqueue_all(jobs) }.to raise_error(AdvancedSneakersActiveJob::PublishNotConfirmed) do |error|
          expect(error.jobs).to eq([confirmed_jobs[1]])
          expect(error.message).to include('1 of 5 jobs')
        end

        expect(jobs - [confirmed_jobs[1]]).to all(be_successfully_enqueued)
        expect(confirmed_jobs[1]).not_to be_successfully_enqueued
        expect(confirmed_jobs[1].enqueue_error).to be(not_confirmed)
        expect(publishers[:publisher]).to have_received(:publish_batch)
      end
    end

    context 'when a publish raises another error' do
      let(:network_error) { Bunny::ConnectionClosedError.new(nil) }

      before do
        allow(publishers[:publisher]).to receive(:publish_batch).and_return([network_error, nil])
      end

      it 'marks each job, then raises that error' do
        expect { described_class.enqueue_all(jobs) }.to raise_error(network_error)

        expect(other_jobs[0]).not_to be_successfully_enqueued
        expect(confirmed_jobs).to all(be_successfully_enqueued)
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

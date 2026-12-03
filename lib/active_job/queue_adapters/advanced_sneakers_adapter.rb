# frozen_string_literal: true

module ActiveJob
  module QueueAdapters
    # == Active Job advanced Sneakers adapter
    #
    # A high-performance RabbitMQ background processing framework for Ruby.
    # Sneakers is being used in production for both I/O and CPU intensive
    # workloads, and have achieved the goals of high-performance and
    # 0-maintenance, as designed.
    #
    # Read more about Sneakers {here}[https://github.com/jondot/sneakers].
    #
    # To use the advanced Sneakers adapter set the queue_adapter config to +:advanced_sneakers+.
    #
    #   Rails.application.config.active_job.queue_adapter = :advanced_sneakers
    class AdvancedSneakersAdapter
      @monitor = Monitor.new

      class << self
        def enqueue(job) #:nodoc:
          publisher, message, options = publish_target(job)
          publisher.publish(message, options)
        end

        def enqueue_at(job, timestamp) #:nodoc:
          publisher, message, options = publish_target(job, timestamp: timestamp)
          publisher.publish(message, options)
        end

        # ActiveJob.perform_all_later (Rails 7.1 and later) calls this with the jobs of one batch.
        #
        # The jobs go to the same publishers as with #enqueue and #enqueue_at. Each publisher gets its
        # jobs as one batch (PublisherConfirms#publish_batch). A publisher with confirms writes all
        # its messages, then waits once for the broker to confirm them, and publishes again the ones
        # that were not confirmed.
        #
        # Every job gets successfully_enqueued and enqueue_error, also when other jobs fail. Then:
        # - if a publish raised an error other than PublishNotConfirmed, the first such error is raised;
        # - else, if the broker did not confirm some jobs, AdvancedSneakersActiveJob::PublishNotConfirmed
        #   is raised, and its #jobs are those jobs.
        # Returns the number of enqueued jobs.
        def enqueue_all(jobs) #:nodoc:
          targets = jobs.map { |job| [job, *publish_target(job, timestamp: job.scheduled_at&.to_f)] }

          targets.group_by { |_job, publisher, _message, _options| publisher }.each do |publisher, group|
            errors = publisher.publish_batch(group.map { |_job, _publisher, message, options| [message, options] })
            record_enqueue_results(group.map(&:first), errors)
          end

          raise_enqueue_all_errors(jobs)

          jobs.count(&:successfully_enqueued?)
        end

        # Resolves the publisher confirms setting of the job class, or config.publisher_confirms when
        # the class has none. Each setting is true, false or a callable that receives the job.
        def publisher_confirms?(job)
          setting = job.class.publisher_confirms
          setting = AdvancedSneakersActiveJob.config.publisher_confirms if setting.nil?
          setting = setting.call(job) if setting.respond_to?(:call)

          setting ? true : false
        end

        def select_publisher(confirms: false)
          confirms ? AdvancedSneakersActiveJob.confirming_publisher : AdvancedSneakersActiveJob.publisher
        end

        # Honors config.delayed_delivery (symbol or callable returning :legacy / :leveled).
        # Unknown or non-symbolizable values fall back to :legacy with a warning.
        # With confirms: true it returns the confirming variant of the selected publisher.
        def select_delayed_publisher(delay: nil, job: nil, confirms: false)
          strategy_value = AdvancedSneakersActiveJob.config.delayed_delivery
          strategy = strategy_value.respond_to?(:call) ? strategy_value.call : strategy_value

          strategy = downgrade_strategy_on_leveled_overflow(strategy, delay: delay, job: job)

          case strategy
          when :leveled, 'leveled'
            confirms ? AdvancedSneakersActiveJob.confirming_leveled_delayed_publisher : AdvancedSneakersActiveJob.leveled_delayed_publisher
          when :legacy, 'legacy'
            legacy_delayed_publisher(confirms: confirms)
          else
            ::ActiveJob::Base.logger.warn { "AdvancedSneakersAdapter: unknown delayed_delivery #{strategy.inspect}, using :legacy" }
            legacy_delayed_publisher(confirms: confirms)
          end
        end

        private

        def record_enqueue_results(jobs, errors)
          jobs.zip(errors).each do |job, error|
            job.successfully_enqueued = error.nil?
            job.enqueue_error = error
          end
        end

        # Returns [publisher, message, options] for the job. A timestamp with a positive delay selects a
        # delayed publisher.
        def publish_target(job, timestamp: nil)
          confirms = publisher_confirms?(job)
          message, options = publish_params(job)
          delay = timestamp ? AdvancedSneakersActiveJob.config.delay_proc.call(timestamp).to_i : 0

          if delay.positive?
            options[:headers] = { 'delay' => delay } # do not use x- prefix because headers exchanges ignore such headers

            [select_delayed_publisher(delay: delay, job: job, confirms: confirms), message, options]
          else
            [select_publisher(confirms: confirms), message, options]
          end
        end

        def raise_enqueue_all_errors(jobs)
          errors = jobs.filter_map(&:enqueue_error)
          return if errors.empty?

          other_error = errors.find { |error| !error.is_a?(AdvancedSneakersActiveJob::PublishNotConfirmed) }
          raise other_error if other_error

          not_confirmed = jobs.reject(&:successfully_enqueued?)
          raise AdvancedSneakersActiveJob::PublishNotConfirmed.new(
            "broker did not confirm #{not_confirmed.size} of #{jobs.size} jobs of the batch (first: #{errors.first.message})",
            jobs: not_confirmed
          )
        end

        def legacy_delayed_publisher(confirms:)
          confirms ? AdvancedSneakersActiveJob.confirming_delayed_publisher : AdvancedSneakersActiveJob.delayed_publisher
        end

        # Returns the original strategy unchanged unless `:leveled` was chosen
        # AND the delay exceeds the leveled publisher's max_delay; in that
        # case downgrades to `:legacy` for this one publish, logs at warn
        # level, and emits an AS::Notifications event for observability.
        def downgrade_strategy_on_leveled_overflow(strategy, delay:, job:)
          return strategy unless [:leveled, 'leveled'].include?(strategy)
          return strategy if delay.nil?

          max_delay = AdvancedSneakersActiveJob.leveled_delayed_publisher.max_delay
          return strategy if delay <= max_delay

          ::ActiveJob::Base.logger.warn do
            "AdvancedSneakersAdapter: delay=#{delay}s exceeds LeveledDelayedPublisher max_delay=#{max_delay}s; " \
              "falling back to :legacy DelayedPublisher for this publish" \
              "#{job ? " (job=#{job.class.name})" : ''}."
          end
          ActiveSupport::Notifications.instrument(
            'advanced_sneakers_activejob.leveled_overflow_to_legacy',
            delay: delay,
            max_delay: max_delay,
            job_class: job&.class&.name,
            queue: (job.respond_to?(:queue_name) ? job.queue_name : nil)
          )

          :legacy
        end

        def publish_params(job)
          @monitor.synchronize do
            [
              Sneakers::ContentType.serialize(job.serialize, AdvancedSneakersActiveJob::CONTENT_TYPE),
              build_publish_params(job).merge(content_type: AdvancedSneakersActiveJob::CONTENT_TYPE)
            ]
          end
        end

        def build_publish_params(job)
          params = merged_publish_options(job)

          unless params.key?(:routing_key)
            params[:routing_key] = job.queue_name.respond_to?(:call) ? job.queue_name.call : job.queue_name
          end

          params
        end

        def merged_publish_options(job)
          publish_options = job.class.publish_options.deep_dup || {}

          publish_options.each do |key, value|
            publish_options[key] = value.call(job) if value.respond_to?(:call)
          end

          publish_options.deep_merge!(job.publish_options) if job.publish_options.present?

          publish_options
        end
      end

      delegate :enqueue, :enqueue_at, :enqueue_all, to: :'ActiveJob::QueueAdapters::AdvancedSneakersAdapter' # compatibility with Rails 5+

      class JobWrapper #:nodoc:
        def work_with_params(msg, delivery_info, headers)
          # compatibility with :sneakers adapter
          msg = ActiveSupport::JSON.decode(msg) unless headers[:content_type] == AdvancedSneakersActiveJob::CONTENT_TYPE

          msg['delivery_info'] = delivery_info
          msg['headers'] = headers
          Base.execute msg
          ack!
        end
      end
    end
  end
end

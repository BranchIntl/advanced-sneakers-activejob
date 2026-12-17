# `:advanced_sneakers` adapter for ActiveJob
[![Build Status](https://github.com/veeqo/advanced-sneakers-activejob/actions/workflows/main.yml/badge.svg?branch=main)](https://github.com/veeqo/advanced-sneakers-activejob/actions/workflows/main.yml) [![Gem Version](https://badge.fury.io/rb/advanced-sneakers-activejob.svg)](https://badge.fury.io/rb/advanced-sneakers-activejob)

Drop-in replacement for `:sneakers` adapter of ActiveJob. Extra features:

1. Tries to [handle unrouted messages](#unrouted-messages)
2. Respects `queue_as` of ActiveJob and defines consumer class per RabbitMQ queue
3. Supports [custom message options](#custom-message-options)
4. Allows to run ActiveJob consumers [separately](#how-to-separate-activejob-consumers) from native Sneakers consumers
5. Support for [`delayed jobs`](https://edgeguides.rubyonrails.org/active_job_basics.html#enqueue-the-job) `GuestsCleanupJob.set(wait: 1.week).perform_later(guest)`
6. [Exponential backoff\*](#exponential-backoff)
7. Exposes [`#delivery_info` & `#headers`](#amqp-metadata) AMQP metadata to job

<p align="center">
  <a href="https://www.veeqo.com/" title="Sponsored by Veeqo">
    <img src="https://static.veeqo.com/assets/sponsored_by_veeqo.png" width="360" />
  </a>
</p>

## Installation

Add this line to your application's Gemfile:

```ruby
gem 'advanced-sneakers-activejob'
```

And then execute:

    $ bundle

Or install it yourself as:

    $ gem install advanced-sneakers-activejob

## Usage

[Configure ActiveJob adapter](https://edgeguides.rubyonrails.org/active_job_basics.html#setting-the-backend)
```ruby
config.active_job.queue_adapter = :advanced_sneakers
```

Run worker for all queues of ActiveJob
```sh
rake sneakers:active_job
```

Run worker for picked queues of ActiveJob
```sh
QUEUES=mailers,foo,bar rake sneakers:active_job
```

Wildcards are supported for queues names with "words" (separator is `.`). Algorithm is similar to the way the [topic exchange matches routing keys](https://www.rabbitmq.com/tutorials/tutorial-five-python.html). `*` (star) substitutes for exactly one word. `#` (hash) substitutes for zero or more words

```sh
QUEUES=mailers,index.*,telemetery.# rake sneakers:active_job
```

## Unrouted messages

If message is published before routing has been configured (e.g. by consumer), it might be lost. To mitigate this problem the adapter uses [:mandatory](http://rubybunny.info/articles/exchanges.html#publishing_messages_as_mandatory) option for publishing messages. RabbitMQ returns unrouted messages back and the publisher is able to handle them:

1. Create queue
2. Create binding
3. Re-publish message

There is a setting `handle_unrouted_messages` in [configuration](#configuration) to disable this behavior. If it is disabled, publisher will only log unrouted messages.

Take into accout that **this process is asynchronous**. It means that in case of network failures or process exit unrouted messages could be lost. The adapter tries to postpone application exit up to 5 seconds in case if there are unrouted messages, but it does not provide any guarantees.

Since v0.8.0 the same reachability holds for **delayed** jobs: any queue the gem's workers consume (bound at subscribe), or that this mandatory republish flow auto-creates (bound at creation), is reachable for both immediate and leveled delayed jobs. Anything that still arrives at the delivery exchange with no matching binding is parked in `delay.delivery.parking` instead of being dropped — see the next section.

## Publishing during connection recovery

The gem works with Bunny 2.24 and Bunny 3.x. Use Bunny 3.1.0 or later.

Bunny 2.x recovers a connection in two steps. First it opens the connection. Then it reopens the channels one by one. Bunny 2.x does not mark the channels as closed during this time. A publish on a channel that Bunny has not reopened yet makes the broker close the connection with `CHANNEL_ERROR - expected 'channel.open'`. The messages in that window are lost with no error.

Bunny 3.1.0 and later mark each channel as closed when they detect a connection failure. A publish on a channel that Bunny has not reopened yet raises `Bunny::ChannelAlreadyClosed`. The publisher then waits until Bunny reopens the same channel, and publishes again. The wait stops after the connection wait limit of the publisher. Then the publisher opens a new channel.

This does not make publishing safe. A message that the publisher writes just before the connection fails can still be lost with no error. To find these losses, use [publisher confirms](#publisher-confirms).

## Publisher confirms

By default, `perform_later` returns when the publisher has written the message to the socket. If the connection fails at that moment, the message can be lost with no error. With [publisher confirms](https://www.rabbitmq.com/docs/confirms#publisher-confirms), the publisher waits until the broker confirms the message.

Publisher confirms are off by default. Turn them on for all jobs:

```ruby
AdvancedSneakersActiveJob.configure do |config|
  config.publisher_confirms = true
end
```

Or turn them on for some jobs only. The callable receives the job and returns `true` or `false`:

```ruby
AdvancedSneakersActiveJob.configure do |config|
  config.publisher_confirms = ->(job) { job.is_a?(PaymentJob) }
end
```

A job class can also set publisher confirms for itself. The class setting overrides `config.publisher_confirms` for that class and its subclasses. It accepts `true`, `false` or a callable that receives the job. With `nil` (the default), the class uses `config.publisher_confirms`:

```ruby
class PaymentJob < ApplicationJob
  self.publisher_confirms = true
end
```

The setting applies to immediate jobs, legacy delayed jobs and leveled delayed jobs. Jobs that the setting selects use separate publishers. Each of these publishers has its own channel in confirm mode. Other jobs use the usual publishers, with no change in behavior or cost.

When a confirm fails, the publisher publishes the same message again. A confirm fails when the broker sends `basic.nack`, when the wait times out, or when the connection recovers before the confirm arrives. `config.publisher_confirm_attempts` sets the number of publishes for one message (default: 3). After the last failed attempt, `perform_later` raises `AdvancedSneakersActiveJob::PublishNotConfirmed`.

`PublishNotConfirmed` is not an `ActiveJob::EnqueueError`. `perform_later` returns `false` for an `EnqueueError` and does not raise it. Callers seldom check that value, so the lost job would stay silent.

### Publisher confirms for a batch of jobs

`ActiveJob.perform_all_later` (Rails 7.1 and later) gives all its jobs to the adapter in one call. Each publisher writes all its messages of the batch, then waits one time for the broker to confirm them. It publishes again only the messages that the broker did not confirm, up to `config.publisher_confirm_attempts` times for each message. A batch of 1,000 jobs thus waits for one round trip, not 1,000.

The class setting and `config.publisher_confirms` select the publisher for each job, as with `perform_later`. One batch can have jobs with and without confirms.

`perform_all_later` sets `successfully_enqueued?` and `enqueue_error` on every job of the batch, also when other jobs fail. When the broker did not confirm some jobs after all attempts, `perform_all_later` raises `AdvancedSneakersActiveJob::PublishNotConfirmed` after the whole batch. `PublishNotConfirmed#jobs` returns these jobs. When a publish fails with a different error, `perform_all_later` raises the first such error.

With `enqueue_after_transaction_commit`, Rails publishes the jobs of a batch after the transaction commits, and not at all when it rolls back. The flags on the jobs are then empty until the commit. When the batch then raises, the error comes from the commit of the outermost transaction: the database changes are already committed, and Rails does not run the `after_commit` callbacks that come after the batch.

Before you turn on publisher confirms, read these points:

- **Publishing becomes at-least-once.** When the publisher cannot know if the broker received a message, it publishes the message again. A consumer can then get the same job two times. Make sure that your jobs are idempotent, or add a guard that skips a job that already ran (for example, keyed on `job_id` and `executions`).
- **Each confirmed publish waits for one broker round trip.** The publisher holds its mutex during the wait, so the confirmed publishes of one process run one at a time. A batch holds the mutex for all its publishes and its one wait. Another thread that publishes on the same publisher waits until the batch is done.
- **A wait can take up to the Bunny `continuation_timeout`** (15 seconds by default) when the connection fails during the wait.
- **The background republish of an unrouted message** (see [Unrouted messages](#unrouted-messages)) also waits for a confirm. If its confirm fails after all attempts, the publisher logs an error. It cannot raise the error to the caller.
- **Consumer-side retries** (`AdvancedSneakersActiveJob::Handler`) do not use publisher confirms.

## Rejected publishes

RabbitMQ rejects a message by closing the channel, for example when the message is over the broker's `max_message_size`. Without publisher confirms, `perform_later` has already returned at that moment. The publisher opens a new channel for the next message, and the rejected job is lost with no error.

Set `on_publish_rejected` to get the reason from the broker:

```ruby
AdvancedSneakersActiveJob.configure do |config|
  config.on_publish_rejected = lambda do |reason:, reply_code:, job_class:, queue_name:, **|
    Rails.logger.error("RabbitMQ rejected a publish: #{reason} (#{reply_code}), job #{job_class}, queue #{queue_name}")
  end
end
```

| Keyword | Value |
|---|---|
| `reason` | The text from the broker, for example `PRECONDITION_FAILED - message size 600000 is larger than configured max size 524288` |
| `reply_code` | The AMQP code: 403, 404, 405 or 406. `nil` if the code is not known |
| `job_class` | The class name of the rejected job, as a String. `nil` when the reason is not the message size |
| `queue_name` | The queue name of the rejected job. `nil` when the reason is not the message size |

Read these points before you use it:

- **It only reports the loss.** It does not publish the job again, and the caller gets no error. To get an error, use [publisher confirms](#publisher-confirms).
- **The gem finds the job by its message size.** For each channel it remembers 50 publishes, and it forgets the smallest messages first. If it does not find the job, `job_class` and `queue_name` are `nil`.
- **It runs one time for each closed channel, not for each lost message.** The broker also drops the messages that came after the rejected one on the same channel. With publisher confirms, each attempt for a rejected message can close a channel and make one call.
- **A reason other than the message size can come without a lost job**, for example after a failed exchange declaration.
- **The time of the call depends on the Bunny version.** With Bunny 3.6, the call for a size rejection comes at once. With Bunny 2.24, it comes on the next publish of the same publisher. For other reasons, it comes on the next publish with all Bunny versions. If there is no next publish, there is no call.
- **The callable runs on its own thread**, so it does not block publishes. The publisher logs an error in it, and the error does not stop a publish. A process that exits at once can end before the callable does.
- **The callable must be thread-safe.** Each call has its own thread, so calls can run at the same time.
- **Give the callable its own timeout** if it uses the network. The gem does not stop a callable that does not return, so each call can leave one more thread.
- **The gem rescues only `StandardError` from the callable.** With `Thread.abort_on_exception = true`, any other error goes to the main thread.
- **If the process cannot start a thread**, the gem does not run the callable. It logs the reason, and the publish continues.
- **Accept other keywords with `**`**, as in the example. A later version can add a keyword, and a callable without `**` then raises an `ArgumentError`.
- **Do not set `on_error` on the channel of a publisher.** Bunny keeps only one `on_error` callback for each channel, so yours replaces the one from the gem, and the gem can miss rejections.

## Leveled delayed delivery: parking unroutable messages

Host setup for leveled delivery is exactly two steps: call `AdvancedSneakersActiveJob.leveled_delayed_publisher.declare_topology!(channel)` once at boot, and attach the alternate-exchange policy shown below. Worker-queue bindings need no manual wiring — consumers bind at subscribe, and queues auto-created by the mandatory republish flow are bound at creation.

**Requirements:** the leveled path declares the `delay.level.*` queues as quorum queues with per-level message TTL (`x-message-ttl`), which RabbitMQ supports on quorum queues only from **3.10** onwards. On older brokers `LeveledDelayedPublisher#declare_topology!` fails fast with `AdvancedSneakersActiveJob::BrokerVersionError` rather than a cryptic `PRECONDITION_FAILED`; run `config.delayed_delivery = :legacy` on brokers below 3.10.

The leveled delayed topology terminates on the `delay.delivery.x` topic exchange. A message reaching it with no matching binding would be silently dropped — the final hop is a broker-internal dead-letter republish, so the `mandatory` flag cannot catch it. As a safety net, `LeveledDelayedPublisher#declare_topology!` also declares:

- durable fanout exchange `delay.delivery.unrouted.x`
- durable quorum queue `delay.delivery.parking`, bound to that exchange

To route unroutable messages into it, attach the alternate exchange to `delay.delivery.x` **via policy** as part of leveled-topology setup:

```sh
rabbitmqctl set_policy delay-delivery-ae '^delay\.delivery\.x$' \
  '{"alternate-exchange":"delay.delivery.unrouted.x"}' --apply-to exchanges
```

The policy (rather than a declare-time `alternate-exchange` argument) is deliberate: the exchange already exists without that argument, and redeclaring an exchange with new arguments fails with 406 `PRECONDITION_FAILED`. Caveats:

- RabbitMQ applies at most **one** policy per resource. If another policy already matches `delay.delivery.x`, merge `"alternate-exchange"` into its definition instead of adding a second policy.
- A declare-time `alternate-exchange` argument would take precedence over the policy — the gem intentionally declares none.

An alternate exchange is a routing fallback, not a retry loop — it cannot duplicate messages (unlike quorum `dead-letter-strategy=at-least-once`, which can redeliver duplicates to the target).

### Redriving parked messages

Parked messages retain their full bit-prefixed routing key (`b19...b0.<queue>`). To redrive:

1. Fix the missing binding (start the consumer, or bind the target queue to `delay.delivery.x` with pattern `#.<queue>`).
2. Shovel `delay.delivery.parking` → `delay.delivery.x`. The preserved routing key re-matches on its own. Do **not** shovel to the `activejob` direct exchange — the bit-prefixed key matches nothing there.

## Custom message options

Advanced sneakers adapter allows to set [custom message options](http://reference.rubybunny.info/Bunny/Exchange.html#publish-instance_method) (e.g. [routing keys](https://www.rabbitmq.com/tutorials/tutorial-four-ruby.html)) on class-level.

```ruby
class MyJob < ActiveJob::Base

  queue_as :some_name

  message_options routing_key: 'my.custom.routing.key',
                  headers: { 'foo' => 'bar' }

  def perform(params)
    # ProcessData.new(params).call
  end
end
```

Procs are also supported
```ruby
class MyJob < ActiveJob::Base

  queue_as :some_name

  message_options routing_key: ->(job) { "process_user_data.#{job.arguments.first.vip? ? 'urgent' : 'regular' }" }

  def perform(user)
    # ProcessUserData.new(user).call
  end
end
```

And also supports custom message options per job
```ruby
MyJob.set(priority: 1, headers: { 'foo' => 'bar' }).perform_later('baz')
```

Read more about message properties:
- https://www.rabbitmq.com/publishers.html#message-properties
- http://reference.rubybunny.info/Bunny/Exchange.html#publish-instance_method

Take into accout that **custom message options are used for publishing only**.

## How to separate ActiveJob consumers

Sneakers comes with `rake sneakers:run` task, which would run all consumers (including ActiveJob ones). If you need to run native sneakers consumers apart from ActiveJob consumers:
1. Set `activejob_workers_strategy` to `:exclude` in [configuration](#configuration)
2. Run `rake sneakers:run` task to run native Sneakers consumers
3. Run `rake sneakers:active_job` task to run ActiveJob consumers

Tip: if you want to see how consumers are grouped, exec `Sneakers::Worker::Classes` in rails console.

## Exponential backoff\*

The adapter enforces `AdvancedSneakersActiveJob::Handler` for ActiveJob consumers. This handler applies [exponential backoff](https://en.wikipedia.org/wiki/Exponential_backoff) if failure is not handled by ActiveJob [`rescue_from`/`retry_on`/`discard_on`](https://edgeguides.rubyonrails.org/active_job_basics.html#retrying-or-discarding-failed-jobs).
Error name is tracked in `x-last-error-name`, error full message is tracked in `x-last-error-details` gzipped & encoded by Base64. To decode error details:

```ruby
ActiveSupport::Gzip.decompress(Base64.decode64(data_from_header))
```

The retry count is tracked in `x-death-count` and passed to `retry_delay_proc`. RabbitMQ 4.x drops `x-death` rows that a client publishes, so the handler cannot rely on `x-death` alone. The handler still updates its `x-death` row and uses the larger of the two counts, so messages published before `x-death-count` keep their count.

\* For RabbitMQ queues amount optimization exponential backoff is not calculated by formula, but predifined. You can customize `retry_delay_proc` in [configuration](#configuration)

## AMQP metadata

Each message in AMQP comes with `delivery_info` and `headers`. `:advanced_sneakers` adapter provides them on job level.

```ruby
class SomeComplexJob < ActiveJob::Base
  before :perform do |job|
    # metadata is available in callbacks
    logger.debug({delivery_info: job.delivery_info, headers: job.headers})
  end

  def perform(msg)
    # metadata is available here as well
    logger.debug({delivery_info: delivery_info, headers: headers})
  end
end
```

## Configuration

```ruby
AdvancedSneakersActiveJob.configure do |config|
  # Should AdvancedSneakersActiveJob try to handle unrouted messages?
  # There are still no guarantees that unrouted message is not lost in case of network failure or process exit.
  # Delayed unrouted messages are not handled.
  config.handle_unrouted_messages = true

  # Should Sneakers build-in runner (e.g. `rake sneakers:run`) run ActiveJob consumers?
  # :include - yes
  # :exclude - no
  # :only - Sneakers runner will run _only_ ActiveJob consumers
  #
  # This setting might be helpful if you want to run ActiveJob consumers apart from native Sneakers consumers.
  # In that case set strategy to :exclude and use `rake sneakers:run` for native and `rake sneakers:active_job` for ActiveJob consumers
  config.activejob_workers_strategy = :include

  # All delayed messages delays are rounded to seconds.
  config.delay_proc = ->(timestamp) { (timestamp - Time.now.to_f).round } } # integer result is expected

  # Delayed queues can be filtered by this prefix (e.g. delayed:60 - queue for messages with 1 minute delay)
  config.delayed_queue_prefix = 'delayed'

  # Delayed options can be customized (e.g. to remove 'x-queue-mode' => 'lazy' for Quorum queues)
  # Default: { 'x-queue-mode' => 'lazy' }
  # config.delayed_queue_options = {}

  # Custom sneakers configuration for ActiveJob publisher & runner
  config.sneakers = {
    connection: Bunny.new('CUSTOM_URL', with: { other: 'options' }),
    exchange: 'activejob',
    handler: AdvancedSneakersActiveJob::Handler
  }

  # Define custom delay for retries, but remember - each unique delay leads to new queue on RabbitMQ side
  config.retry_delay_proc = ->(count) { AdvancedSneakersActiveJob::EXPONENTIAL_BACKOFF[count] }

  # Connection for publishers:
  #   nil (default)  - publishers use the connection of consumers.
  #   Bunny::Session - all publishers share this connection.
  #   callable       - returns a new Bunny::Session. Each publisher calls it once, on its first publish,
  #                    to build its own connection. Use it to set up each connection, for example with
  #                    recovery callbacks.
  config.publish_connection = -> { Bunny.new('CUSTOM_URL', other: 'options') }

  # Log level of "rake sneakers:active_job" output
  config.log_level = :info

  # Wait for a broker confirm for each published job (true, false, or a callable that receives the job).
  # A job class can override it with `self.publisher_confirms = ...`.
  config.publisher_confirms = false

  # Number of publishes for one message when its confirm fails. Then AdvancedSneakersActiveJob::PublishNotConfirmed is raised.
  config.publisher_confirm_attempts = 3

  # Called when the broker closes a publish channel with an error, for example for a message over its size limit.
  # Default: nil. See "Rejected publishes".
  config.on_publish_rejected = ->(reason:, reply_code:, job_class:, queue_name:, **) { MyErrorTracker.notify(reason) }
end
```

## Contributing

Bug reports and pull requests are welcome on GitHub at https://github.com/veeqo/advanced-sneakers-activejob.

## License

The gem is available as open source under the terms of the [MIT License](https://opensource.org/licenses/MIT).

## About [Veeqo](https://www.veeqo.com)

At Veeqo, our team of Engineers is on a mission to create a world-class Inventory and Shipping platform, built to the highest standards in best coding practices. We are a growing team, looking for other passionate developers to [join us](https://veeqo-ltd.breezy.hr/) on our journey. If you're looking for a career working for one of the most exciting tech companies in ecommerce, we want to hear from you.

[Veeqo developers blog](https://devs.veeqo.com)

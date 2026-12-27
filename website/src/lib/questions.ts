/** Questions and answers. Links are Markdown. */

export const QUESTIONS: { question: string; answer: string }[] = [
  {
    question: "Does Fairlane need Redis or a message broker?",
    answer:
      "No. Jobs, leases, schedules and history are tables in your database. [Redis can wake idle workers sooner](/docs/databases/#redis), and when it is down, workers go on polling. If other systems already use RabbitMQ, Kafka, Amazon SQS or NATS, [a bridge](/features/message-brokers/) turns their messages into jobs.",
  },
  {
    question: "Which databases and Python versions work?",
    answer:
      "Python 3.12 or newer. Version 0.2 is verified on SQLite, PostgreSQL 17, MySQL 8.4 and SQL Server 2022, with and without Redis. [Compare the databases](/databases/).",
  },
  {
    question: "Is a job run exactly once?",
    answer:
      "No, and no queue can promise that for effects in other systems. A handler can run more than once if its worker dies. Fairlane gives each step a key that stays the same in every attempt, and refuses to repeat a step you marked as unrepeatable. [Avoid duplicate side effects](/guides/avoid-duplicate-side-effects/).",
  },
  {
    question: "What happens to a job when its worker crashes?",
    answer:
      "A running job is leased for 30 seconds and renewed every 10. When the lease ends, another worker takes the job over. Nothing the old worker does afterwards can change the job in Fairlane. [Read about leases](/docs/workers/#leases).",
  },
  {
    question: "Does Fairlane solve the noisy neighbor problem?",
    answer:
      "Yes, between tenants. A tenant is one company or workspace that shares your app. Set how many jobs each one may run at once, and a long backlog of one does not hold up another. When the worker counts CPU and memory, tenants also take turns. [Read about noisy neighbors](/guides/noisy-neighbor/).",
  },
  {
    question: "Does it work without tenants?",
    answer:
      "Yes. Leave the tenant out, and jobs start in the order in which they were submitted. In an app with tenants, jobs of the system itself need none either, and they count together like one more tenant. [Choose what the tenant is](/features/tenant-fairness/#what-should-i-use-as-the-tenant).",
  },
  {
    question: "How many jobs run at once?",
    answer:
      "50 on each worker. `FAIRLANE_JOBS_AT_ONCE` changes it. Or give the worker its CPU and memory, and as many run as fit. [How many jobs run at once](/docs/workers/#how-many-jobs-run-at-once).",
  },
  {
    question: "Can I run synchronous or CPU-heavy code?",
    answer:
      "Yes. Give the job the compute profile and write a plain function. It runs in a child process, so it cannot block the event loop. [Run CPU-heavy jobs](/guides/cpu-bound-jobs/).",
  },
  {
    question: "How many database connections does it use?",
    answer:
      "Each client opens at most `FAIRLANE_POOL_SIZE` connections, five by default. More running jobs do not add connections, because a handler never holds one. A PostgreSQL worker opens one more to listen. [Count your connections](/docs/databases/#connections).",
  },
  {
    question: "How fast is it?",
    answer:
      "Every start and end of a job is stored durably, so your database sets the pace. [The performance page](/docs/performance/) has measured start times, throughput and queues of 100,000 jobs on each database, with the commands to repeat them.",
  },
  {
    question: "Does it run on Windows?",
    answer:
      "The library and the worker support Linux, macOS and Windows. On Windows the time zone data for recurring jobs is installed with Fairlane. [Stopping a worker](/docs/workers/#shutdown) uses Ctrl-Break there.",
  },
  {
    question: "Where are payloads stored, and are they encrypted?",
    answer:
      "Payloads and results are readable JSON in your database. Store secrets elsewhere and pass a reference. Commands show payloads only when you add `--content`. [Read about secrets and trust](/docs/databases/#secrets-and-trust).",
  },
  {
    question: "What does it cost?",
    answer: "Nothing. Fairlane is open source under the Apache License 2.0.",
  },
];

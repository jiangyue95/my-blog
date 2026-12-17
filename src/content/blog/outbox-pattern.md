---
title: "The Outbox Pattern: Solving the Dual-Write Problem"
description: "How I use a transactional outbox in Jastodon to save a post and reliably queue its ActivityPub deliveries."
pubDate: 2026-12-17
---

I first understood the transactional outbox pattern properly when I built [Jastodon](https://github.com/jiangyue95/jastodon), a small federated server that can publish posts to other servers over ActivityPub.

When I publish a post, Jastodon must save it locally and send a `Create` activity to each follower's remote inbox. These are two separate systems: my database and another server reached over HTTP. If I save the post and the process stops before sending, my local timeline shows a post that my followers never receive. If I send first and the database write fails, followers may see a post that my server does not have.

This is the **dual-write problem**. The transactional outbox gives me a way to make the database part atomic, then retry the network delivery separately.

## The Jastodon flow

Jastodon writes the new `Note` and one pending delivery per follower in the same database transaction. A scheduled worker later reads due deliveries and sends each ActivityPub body to its remote inbox.

```mermaid
sequenceDiagram
    actor Owner
    participant Service as NoteService
    participant DB as Jastodon database
    participant Worker as DeliveryWorker
    participant Remote as Follower's server

    Owner->>Service: Publish a Note
    Service->>DB: BEGIN transaction
    Service->>DB: Save Note
    Service->>DB: Enqueue Create activity for each follower
    Service->>DB: COMMIT Note and deliveries
    Note over DB: Either all local writes commit, or none do
    Worker->>DB: Find due PENDING deliveries
    DB-->>Worker: Delivery rows
    Worker->>Remote: Signed ActivityPub POST
    Remote-->>Worker: HTTP response
    Worker->>DB: Mark delivered, retry later, or mark failed
```

There is no message broker in this example. The outbox is the `deliveries` table, and the relay is a Spring worker that makes signed HTTP requests. The same pattern applies because the important boundary is still between a local transaction and an unreliable external system.

## The transaction in my Java code

This is the core of [`NoteService.create`](https://github.com/jiangyue95/jastodon/blob/main/src/main/java/com/yue/jastodon/federation/note/NoteService.java):

```java
@Transactional
Note create(String content) {
    Note note = new Note(idGenerator.generateId(), content, clock.instant().truncatedTo(ChronoUnit.MICROS));
    noteRepository.save(note);

    String body = jsonMapper.writeValueAsString(CreateNote.of(NoteDocument.of(note, federationProperties)));
    for (Follower follower : followerRepository.findAll()) {
        deliveryRepository.enqueue(follower.inbox(), body, note.published());
    }
    return note;
}
```

`@Transactional` covers both `noteRepository.save` and each `deliveryRepository.enqueue`. If an enqueue fails, the transaction rolls back the Note too. If the transaction commits, the Note and the pending delivery rows are durable together. The HTTP calls happen later, outside this request transaction.

The activity body is created once and stored with each delivery. Its ActivityPub ID is derived from the Note ID, so a retry sends the same activity identity instead of inventing a new activity each time.

## The worker and retries

[`DeliveryWorker`](https://github.com/jiangyue95/jastodon/blob/main/src/main/java/com/yue/jastodon/federation/delivery/DeliveryWorker.java) finds due rows and sends them. A successful response marks a row delivered. Temporary HTTP failures and network errors are retried; permanent failures are marked failed. The retry policy increases the delay between attempts and eventually stops retrying.

This creates an important failure window: a remote server may accept the POST, then Jastodon may crash before it marks the row delivered. The worker will send that delivery again later. So the outbox provides **at-least-once delivery attempts**, not exactly-once delivery.

Keeping the same ActivityPub ID across attempts gives the receiving server a stable identity it can use to recognize a repeated activity. Still, the sender cannot guarantee exactly-once processing across an HTTP boundary; it must tolerate a retry after an uncertain response.

## Why I like this pattern

The useful idea is that I do not try to make a database transaction include a remote HTTP request. Instead, I store the intent to send in the same transaction as the Note, then let a worker retry delivery from durable state.

That makes the failure story concrete. If the local transaction fails, there is no Note and no queued delivery. If it commits, every intended delivery is recorded and can be attempted later. The trade-off is that I need a worker, retry policy, and a way to handle repeated requests, but the consistency boundary is clear.

The implementation and its rollback and delivery tests are in the [Jastodon repository](https://github.com/jiangyue95/jastodon). The general pattern is also described by [microservices.io](https://microservices.io/patterns/data/transactional-outbox.html) and [AWS Prescriptive Guidance](https://docs.aws.amazon.com/prescriptive-guidance/latest/cloud-design-patterns/transactional-outbox.html).

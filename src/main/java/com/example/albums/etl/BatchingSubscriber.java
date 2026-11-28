package com.example.albums.etl;

import com.example.albums.model.Album;
import org.reactivestreams.Subscription;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import reactor.core.publisher.BaseSubscriber;
import reactor.core.publisher.Mono;
import reactor.core.publisher.Sinks;

import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Function;

/**
 * Pulls albums from upstream in batches: request(batchSize) -> batchSize x onNext() ->
 * wait until the whole batch is saved -> request(batchSize) again.
 */
class BatchingSubscriber extends BaseSubscriber<Album> {

    private static final Logger log = LoggerFactory.getLogger(BatchingSubscriber.class);

    private final int batchSize;
    private final Function<Album, Mono<Integer>> saver;

    private final AtomicInteger batchPending;               // saves of the current batch still running
    private final AtomicInteger inFlight = new AtomicInteger();
    private final AtomicInteger inserted = new AtomicInteger();
    private final AtomicBoolean upstreamDone = new AtomicBoolean();
    private final AtomicBoolean finished = new AtomicBoolean();
    private final Sinks.Empty<Void> completion = Sinks.empty();

    BatchingSubscriber(int batchSize, Function<Album, Mono<Integer>> saver) {
        this.batchSize = batchSize;
        this.saver = saver;
        this.batchPending = new AtomicInteger(batchSize);
    }

    /** Completes when upstream is exhausted AND every save has finished; errors if upstream fails. */
    Mono<Void> completion() {
        return completion.asMono();
    }

    @Override
    protected void hookOnSubscribe(Subscription subscription) {
        request(batchSize);
    }

    @Override
    protected void hookOnNext(Album album) {
        log.info("onNext(id={})", album.id());
        inFlight.incrementAndGet();
        saver.apply(album)
                .doOnNext(inserted::addAndGet)
                .onErrorResume(e -> {
                    log.warn("Saving album id={} failed: {}", album.id(), e.getMessage());
                    return Mono.empty();
                })
                .doFinally(signal -> onSaveFinished())
                .subscribe();
    }

    @Override
    protected void hookOnComplete() {
        upstreamDone.set(true);
        completeIfDone();
    }

    @Override
    protected void hookOnError(Throwable throwable) {
        completion.tryEmitError(throwable);
    }

    private void onSaveFinished() {
        inFlight.decrementAndGet();
        if (batchPending.decrementAndGet() == 0) {
            batchPending.set(batchSize);
            if (!upstreamDone.get()) {
                request(batchSize);
            }
        }
        completeIfDone();
    }

    private void completeIfDone() {
        if (upstreamDone.get() && inFlight.get() == 0 && finished.compareAndSet(false, true)) {
            log.info("Upstream exhausted and all saves finished, {} new rows inserted", inserted.get());
            completion.tryEmitEmpty();
        }
    }
}

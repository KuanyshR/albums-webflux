package com.example.albums.etl;

import com.example.albums.model.Album;
import org.junit.jupiter.api.Test;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;
import reactor.test.StepVerifier;

import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicInteger;

import static org.assertj.core.api.Assertions.assertThat;

class BatchingSubscriberTest {

    @Test
    void requestsUpstreamInBatchesOf20AndSavesEverything() {
        List<Long> requests = new CopyOnWriteArrayList<>();
        AtomicInteger saved = new AtomicInteger();

        Flux<Album> source = Flux.range(1, 100)
                .map(i -> new Album(1, i, "title " + i))
                .doOnRequest(requests::add);

        BatchingSubscriber subscriber = new BatchingSubscriber(20, album -> {
            saved.incrementAndGet();
            return Mono.just(1);
        });
        source.subscribe(subscriber);

        StepVerifier.create(subscriber.completion()).verifyComplete();

        assertThat(saved.get()).isEqualTo(100);
        assertThat(requests).isNotEmpty().allMatch(n -> n == 20L);
    }
}

package com.example.albums.etl;

import com.example.albums.model.Album;
import com.example.albums.repository.AlbumRepository;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.boot.context.event.ApplicationReadyEvent;
import org.springframework.context.event.EventListener;
import org.springframework.http.HttpHeaders;
import org.springframework.http.MediaType;
import org.springframework.stereotype.Component;
import org.springframework.web.reactive.function.client.WebClient;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;

/** ETL: https://jsonplaceholder.typicode.com/albums -> albums table, on application startup. */
@Component
@ConditionalOnProperty(prefix = "app.etl", name = "enabled", havingValue = "true", matchIfMissing = true)
public class AlbumSetup {

    private static final Logger log = LoggerFactory.getLogger(AlbumSetup.class);

    private final AlbumRepository repository;
    private final WebClient webClient;
    private final int batchSize;
    private final String mode;

    public AlbumSetup(AlbumRepository repository,
                      WebClient.Builder webClientBuilder,
                      @Value("${app.etl.source-url}") String sourceUrl,
                      @Value("${app.etl.batch-size:20}") int batchSize,
                      @Value("${app.etl.mode:backpressure}") String mode) {
        this.repository = repository;
        this.batchSize = batchSize;
        this.mode = mode;
        this.webClient = webClientBuilder
                .baseUrl(sourceUrl)
                // some CDNs reject requests without a User-Agent
                .defaultHeader(HttpHeaders.USER_AGENT, "Mozilla/5.0 (compatible; albums-etl/1.0)")
                .defaultHeader(HttpHeaders.ACCEPT, MediaType.APPLICATION_JSON_VALUE)
                .build();
    }

    @EventListener(ApplicationReadyEvent.class)
    public void run() {
        Mono<Void> etl = "simple".equalsIgnoreCase(mode) ? loadAll() : loadWithBackpressure();
        etl.then(repository.syncIdSequence())
                .subscribe(
                        seq -> log.info("ETL finished, id sequence synced (max id = {})", seq),
                        e -> log.error("ETL failed", e));
    }

    /** 3.1 + 3.2: request the items and parse the JSON array reactively, element by element. */
    Flux<Album> fetchAlbums() {
        return webClient.get()
                .uri("/albums")
                .retrieve()
                .bodyToFlux(Album.class);
    }

    /** Task 1 baseline: no explicit backpressure, upstream is asked for everything (flatMap requests in bulk). */
    Mono<Void> loadAll() {
        return fetchAlbums()
                .flatMap(this::save)
                .then();
    }

    /** Task 3: request(20) -> 20 x onNext() -> request(20) -> ... */
    Mono<Void> loadWithBackpressure() {
        return Mono.defer(() -> {
            BatchingSubscriber subscriber = new BatchingSubscriber(batchSize, this::save);
            fetchAlbums()
                    .doOnRequest(n -> log.info("request({})", n))
                    .subscribe(subscriber);
            return subscriber.completion();
        });
    }

    Mono<Integer> save(Album album) {
        return repository.insertIfAbsent(album.id(), album.userId(), album.title())
                .onErrorResume(e -> {
                    log.warn("Skipping album id={}: {}", album.id(), e.getMessage());
                    return Mono.just(0);
                });
    }
}

package com.example.albums.web;

import com.example.albums.model.Album;
import com.example.albums.service.AlbumAlreadyExistsException;
import com.example.albums.service.AlbumService;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.http.HttpStatus;
import org.springframework.test.web.reactive.server.WebTestClient;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;

import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

class AlbumRouterTest {

    private AlbumService service;
    private WebTestClient client;

    @BeforeEach
    void setUp() {
        service = mock(AlbumService.class);
        client = WebTestClient
                .bindToRouterFunction(new AlbumRouter().albumRoutes(new AlbumHandler(service)))
                .build();
    }

    @Test
    void createReturns201() {
        when(service.create("Holiday", null)).thenReturn(Mono.just(new Album(null, 101, "Holiday")));

        client.post().uri("/api/v1/album/{name}", "Holiday")
                .exchange()
                .expectStatus().isCreated()
                .expectBody()
                .jsonPath("$.id").isEqualTo(101)
                .jsonPath("$.title").isEqualTo("Holiday");
    }

    @Test
    void createDuplicateReturns409() {
        when(service.create("Holiday", null))
                .thenReturn(Mono.error(new AlbumAlreadyExistsException("Holiday")));

        client.post().uri("/api/v1/album/{name}", "Holiday")
                .exchange()
                .expectStatus().isEqualTo(HttpStatus.CONFLICT)
                .expectBody()
                .jsonPath("$.message").isEqualTo("Album with name 'Holiday' already exists");
    }

    @Test
    void searchReturnsMatches() {
        when(service.search("hol")).thenReturn(Flux.just(new Album(1, 1, "holiday"), new Album(2, 2, "Holy")));

        client.get().uri("/api/v1/album?q=hol")
                .exchange()
                .expectStatus().isOk()
                .expectBodyList(Album.class).hasSize(2);
    }
}

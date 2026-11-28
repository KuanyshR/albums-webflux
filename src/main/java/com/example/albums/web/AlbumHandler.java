package com.example.albums.web;

import com.example.albums.model.Album;
import com.example.albums.service.AlbumService;
import com.example.albums.service.InvalidAlbumException;
import org.springframework.http.HttpStatus;
import org.springframework.http.MediaType;
import org.springframework.stereotype.Component;
import org.springframework.web.reactive.function.server.ServerRequest;
import org.springframework.web.reactive.function.server.ServerResponse;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;

@Component
public class AlbumHandler {

    private final AlbumService service;

    public AlbumHandler(AlbumService service) {
        this.service = service;
    }

    /** POST /api/v1/album/{albumName}[?userId=1] */
    public Mono<ServerResponse> create(ServerRequest request) {
        String name = request.pathVariable("albumName");
        return Mono.defer(() -> service.create(name, parseUserId(request)))
                .flatMap(album -> ServerResponse.status(HttpStatus.CREATED)
                        .contentType(MediaType.APPLICATION_JSON)
                        .bodyValue(album));
    }

    /** GET /api/v1/album?q=... */
    public Mono<ServerResponse> search(ServerRequest request) {
        Flux<Album> albums = service.search(request.queryParam("q").orElse(null));
        return ServerResponse.ok()
                .contentType(MediaType.APPLICATION_JSON)
                .body(albums, Album.class);
    }

    private static Integer parseUserId(ServerRequest request) {
        return request.queryParam("userId").map(value -> {
            try {
                return Integer.valueOf(value.trim());
            } catch (NumberFormatException ex) {
                throw new InvalidAlbumException("userId must be an integer");
            }
        }).orElse(null);
    }
}

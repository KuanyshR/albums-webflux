package com.example.albums.web;

import com.example.albums.service.AlbumAlreadyExistsException;
import com.example.albums.service.InvalidAlbumException;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.http.HttpStatus;
import org.springframework.http.MediaType;
import org.springframework.web.reactive.function.server.RouterFunction;
import org.springframework.web.reactive.function.server.RouterFunctions;
import org.springframework.web.reactive.function.server.ServerResponse;
import reactor.core.publisher.Mono;

@Configuration
public class AlbumRouter {

    @Bean
    public RouterFunction<ServerResponse> albumRoutes(AlbumHandler handler) {
        return RouterFunctions.route()
                .POST("/api/v1/album/{albumName}", handler::create)
                .GET("/api/v1/album", handler::search)
                .onError(AlbumAlreadyExistsException.class,
                        (e, request) -> error(HttpStatus.CONFLICT, e.getMessage()))
                .onError(InvalidAlbumException.class,
                        (e, request) -> error(HttpStatus.BAD_REQUEST, e.getMessage()))
                .build();
    }

    private static Mono<ServerResponse> error(HttpStatus status, String message) {
        return ServerResponse.status(status)
                .contentType(MediaType.APPLICATION_JSON)
                .bodyValue(new ApiError(status.value(), status.getReasonPhrase(), message));
    }
}

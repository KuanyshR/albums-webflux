package com.example.albums.service;

import com.example.albums.model.Album;
import com.example.albums.repository.AlbumRepository;
import io.r2dbc.spi.R2dbcDataIntegrityViolationException;
import org.springframework.dao.DataIntegrityViolationException;
import org.springframework.stereotype.Service;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;

@Service
public class AlbumService {

    static final int MAX_TITLE_LENGTH = 255;

    private final AlbumRepository repository;

    public AlbumService(AlbumRepository repository) {
        this.repository = repository;
    }

    public Mono<Album> create(String rawName, Integer userId) {
        String name = rawName == null ? "" : rawName.trim();
        if (name.isEmpty()) {
            return Mono.error(new InvalidAlbumException("Album name must not be blank"));
        }
        if (name.length() > MAX_TITLE_LENGTH) {
            return Mono.error(new InvalidAlbumException(
                    "Album name must be at most " + MAX_TITLE_LENGTH + " characters"));
        }

        return repository.existsByTitle(name)
                .flatMap(exists -> exists
                        ? Mono.<Album>error(new AlbumAlreadyExistsException(name))
                        : repository.save(new Album(userId, null, name)))
                // two concurrent requests can both pass existsByTitle; the unique index catches the loser
                .onErrorMap(AlbumService::isIntegrityViolation, e -> new AlbumAlreadyExistsException(name));
    }

    public Flux<Album> search(String q) {
        if (q == null || q.isBlank()) {
            return repository.findAllOrdered();
        }
        return repository.searchByTitle(escapeLike(q.trim()));
    }

    private static boolean isIntegrityViolation(Throwable t) {
        return t instanceof DataIntegrityViolationException
                || t instanceof R2dbcDataIntegrityViolationException;
    }

    private static String escapeLike(String q) {
        return q.replace("\\", "\\\\").replace("%", "\\%").replace("_", "\\_");
    }
}

package com.example.albums.repository;

import com.example.albums.model.Album;
import org.springframework.data.r2dbc.repository.Modifying;
import org.springframework.data.r2dbc.repository.Query;
import org.springframework.data.repository.query.Param;
import org.springframework.data.repository.reactive.ReactiveCrudRepository;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;

public interface AlbumRepository extends ReactiveCrudRepository<Album, Integer> {

    Mono<Boolean> existsByTitle(String title);

    @Query("SELECT * FROM albums ORDER BY id")
    Flux<Album> findAllOrdered();

    /** Case-insensitive "contains" search. {@code q} must already have LIKE wildcards escaped. */
    @Query("SELECT * FROM albums WHERE title ILIKE '%' || :q || '%' ORDER BY id")
    Flux<Album> searchByTitle(@Param("q") String q);

    /**
     * Insert with an explicit id (needed by the ETL, which keeps the source ids).
     * save() cannot be used for that: for an entity with a non-null id Spring Data issues an UPDATE.
     * ON CONFLICT DO NOTHING makes the import idempotent. Emits the number of inserted rows (0 or 1).
     */
    @Modifying
    @Query("INSERT INTO albums (id, user_id, title) VALUES (:id, :userId, :title) ON CONFLICT DO NOTHING")
    Mono<Integer> insertIfAbsent(@Param("id") Integer id,
                                 @Param("userId") Integer userId,
                                 @Param("title") String title);

    /** After importing rows with explicit ids, move the identity sequence past MAX(id) so POST gets fresh ids. */
    @Query("SELECT setval(pg_get_serial_sequence('albums', 'id'), "
            + "COALESCE((SELECT MAX(id) FROM albums), 1), "
            + "(SELECT COUNT(*) > 0 FROM albums))")
    Mono<Long> syncIdSequence();
}

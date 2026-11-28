package com.example.albums.model;

import org.springframework.data.annotation.Id;
import org.springframework.data.relational.core.mapping.Column;
import org.springframework.data.relational.core.mapping.Table;

/**
 * Album as served by jsonplaceholder: {"userId": 1, "id": 1, "title": "..."}.
 * The same record is used as JSON payload and as database row.
 */
@Table("albums")
public record Album(
        @Column("user_id") Integer userId,
        @Id Integer id,
        String title) {
}

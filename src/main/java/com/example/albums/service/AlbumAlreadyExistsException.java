package com.example.albums.service;

public class AlbumAlreadyExistsException extends RuntimeException {

    public AlbumAlreadyExistsException(String name) {
        super("Album with name '" + name + "' already exists");
    }
}

package com.example.albums.service;

public class InvalidAlbumException extends RuntimeException {

    public InvalidAlbumException(String message) {
        super(message);
    }
}

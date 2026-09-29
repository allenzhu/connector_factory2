package io.automq.provider.integration.azure;

final class TokenResponse {
    private final String accessToken;
    private final long expiresIn;

    TokenResponse(String accessToken, long expiresIn) {
        this.accessToken = accessToken;
        this.expiresIn = expiresIn;
    }

    String getAccessToken() {
        return accessToken;
    }

    long getExpiresIn() {
        return expiresIn;
    }
}

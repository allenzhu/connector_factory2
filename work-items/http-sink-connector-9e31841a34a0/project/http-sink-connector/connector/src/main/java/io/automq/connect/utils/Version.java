package io.automq.connect.utils;

public final class Version {
    private Version() {
    }

    public static String forClass(Class<?> type) {
        Package pkg = type == null ? null : type.getPackage();
        String version = pkg == null ? null : pkg.getImplementationVersion();
        return version == null || version.isBlank() ? "1.7.14" : version;
    }
}

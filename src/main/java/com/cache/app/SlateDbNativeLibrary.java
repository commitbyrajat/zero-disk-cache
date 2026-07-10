package com.cache.app;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.io.InputStream;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.util.Locale;

final class SlateDbNativeLibrary {
    private static final Logger log = LoggerFactory.getLogger(SlateDbNativeLibrary.class);
    private static final String LIBRARY_OVERRIDE_PROPERTY = "uniffi.component.slatedb.libraryOverride";
    private static final String LIBRARY_BASE_NAME = "slatedb_uniffi";
    private static volatile boolean initialized;

    private SlateDbNativeLibrary() {
    }

    static synchronized void initialize() {
        if (initialized || System.getProperty(LIBRARY_OVERRIDE_PROPERTY) != null) {
            log.info("SlateDB native library already initialized: override={}", System.getProperty(LIBRARY_OVERRIDE_PROPERTY));
            initialized = true;
            return;
        }

        String resourcePath = nativeResourcePath();
        Path target = Path.of(System.getProperty("java.io.tmpdir"), "slatedb-native", resourcePath)
                .toAbsolutePath()
                .normalize();

        try (InputStream library = SlateDbNativeLibrary.class.getClassLoader().getResourceAsStream(resourcePath)) {
            if (library == null) {
                throw new IllegalStateException("SlateDB native library not found on classpath: " + resourcePath);
            }

            Files.createDirectories(target.getParent());
            Files.copy(library, target, StandardCopyOption.REPLACE_EXISTING);
            target.toFile().setReadable(true, false);
            target.toFile().setExecutable(true, false);
            System.setProperty(LIBRARY_OVERRIDE_PROPERTY, target.toString());
            initialized = true;
            log.info("SlateDB native library extracted: resource={}, target={}, overrideProperty={}",
                    resourcePath,
                    target,
                    LIBRARY_OVERRIDE_PROPERTY);
        } catch (IOException e) {
            throw new IllegalStateException("Failed to extract SlateDB native library: " + resourcePath, e);
        }
    }

    private static String nativeResourcePath() {
        String os = System.getProperty("os.name", "").toLowerCase(Locale.ROOT);
        String arch = System.getProperty("os.arch", "").toLowerCase(Locale.ROOT);

        String platform;
        String libraryFile;
        if (os.contains("linux")) {
            platform = "linux-" + normalizeArch(arch);
            libraryFile = "lib" + LIBRARY_BASE_NAME + ".so";
        } else if (os.contains("mac") || os.contains("darwin")) {
            platform = "darwin-" + normalizeArch(arch);
            libraryFile = "lib" + LIBRARY_BASE_NAME + ".dylib";
        } else if (os.contains("win")) {
            platform = "win32-" + normalizeArch(arch);
            libraryFile = LIBRARY_BASE_NAME + ".dll";
        } else {
            throw new IllegalStateException("Unsupported OS for SlateDB native library: " + os);
        }

        return platform + "/" + libraryFile;
    }

    private static String normalizeArch(String arch) {
        return switch (arch) {
            case "x86_64", "amd64" -> "x86-64";
            case "aarch64", "arm64" -> "aarch64";
            default -> throw new IllegalStateException("Unsupported CPU architecture for SlateDB native library: " + arch);
        };
    }
}

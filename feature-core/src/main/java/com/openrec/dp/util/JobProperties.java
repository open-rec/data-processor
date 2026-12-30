package com.openrec.dp.util;

import java.io.IOException;
import java.io.InputStream;
import java.io.InputStreamReader;
import java.nio.charset.Charset;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Properties;

/** Load the engine's bundled defaults, then apply the optional Java properties file. */
public final class JobProperties {
    private JobProperties() {}

    public static Properties load(ClassLoader loader, Charset charset, String[] args) throws IOException {
        Properties properties = new Properties();
        try (InputStream defaults = loader.getResourceAsStream("dp.properties")) {
            if (defaults == null) {
                throw new IllegalStateException("dp.properties not found");
            }
            properties.load(new InputStreamReader(defaults, charset));
        }
        if (args.length > 0) {
            try (InputStream overrides = Files.newInputStream(Path.of(args[0]))) {
                properties.load(overrides);
            }
        }
        return properties;
    }
}

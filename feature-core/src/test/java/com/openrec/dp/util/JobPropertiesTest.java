package com.openrec.dp.util;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertThrows;

import java.net.URL;
import java.net.URLClassLoader;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Properties;

import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;

public class JobPropertiesTest {
    @Rule
    public TemporaryFolder temporary = new TemporaryFolder();

    @Test
    public void overridesOnlyNamedPropertiesAndRequiresPackagedDefaults() throws Exception {
        Path root = temporary.getRoot().toPath();
        try (URLClassLoader loader = new URLClassLoader(new URL[] {root.toUri().toURL()}, null)) {
            assertThrows(IllegalStateException.class,
                () -> JobProperties.load(loader, StandardCharsets.UTF_8, new String[0]));
            Files.writeString(root.resolve("dp.properties"), "topic=event\nname=测试\n");
            Path custom = Files.writeString(root.resolve("custom.properties"), "topic=custom\n");
            Properties settings = JobProperties.load(loader, StandardCharsets.UTF_8, new String[] {custom.toString()});
            assertEquals("custom", settings.getProperty("topic"));
            assertEquals("测试", settings.getProperty("name"));
        }
    }
}

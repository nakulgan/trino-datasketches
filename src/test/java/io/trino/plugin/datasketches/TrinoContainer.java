package io.trino.plugin.datasketches;

import org.testcontainers.containers.GenericContainer;
import org.testcontainers.containers.wait.strategy.Wait;
import org.testcontainers.utility.MountableFile;

import java.nio.file.Path;
import java.time.Duration;

/**
 * Testcontainers wrapper that starts a Trino coordinator with the
 * datasketches plugin jar mounted into the plugin directory.
 */
public class TrinoContainer
        extends GenericContainer<TrinoContainer>
{
    private static final int TRINO_PORT = 8080;
    // Not "datasketches": Trino ships its own plugin there, and a shared folder mixes the classes of both
    private static final String PLUGIN_DIR = "/usr/lib/trino/plugin/datasketches-functions";

    public TrinoContainer(String trinoVersion)
    {
        super("trinodb/trino:" + trinoVersion);
        withExposedPorts(TRINO_PORT);
        // /v1/info returns 200 early; wait for state=ACTIVE to ensure queries work
        waitingFor(Wait.forHttp("/v1/info/state")
                .forPort(TRINO_PORT)
                .forStatusCode(200)
                .forResponsePredicate(body -> body.contains("ACTIVE"))
                .withStartupTimeout(Duration.ofMinutes(2)));
    }

    /**
     * Mount the fat plugin jar into the container's plugin directory.
     */
    public TrinoContainer withPluginJar(Path jarPath)
    {
        withCopyFileToContainer(
                MountableFile.forHostPath(jarPath),
                PLUGIN_DIR + "/" + jarPath.getFileName());
        return this;
    }

    public String getJdbcUrl()
    {
        return String.format("jdbc:trino://%s:%d/memory/default",
                getHost(), getMappedPort(TRINO_PORT));
    }
}

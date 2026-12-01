# kafka-clients version to compile/test against; empty means the pom default (kafka.version)
KAFKA_VERSION ?=
KAFKA_OPTS = $(if $(KAFKA_VERSION),-Dkafka.version=$(KAFKA_VERSION))

# older kafka-clients jars bundled in lib/kafka-clients for `--kafka_version`.
# these are kept out of pom.xml so dependabot doesn't flag them; the current
# version comes from pom.xml and is copied in by `mvn package`.
LEGACY_KAFKA_VERSIONS = 0.8.2.2 0.9.0.1 0.10.0.1 0.10.2.1 0.11.0.1 1.0.0 2.7.0 3.4.0
export JAVA_TOOL_OPTIONS = -Dorg.slf4j.simpleLogger.log.org.apache.maven.cli.transfer.Slf4jMavenTransferListener=warn

all: compile

test:
	mvn -B test ${KAFKA_OPTS}

compile:
	mvn -B compile ${KAFKA_OPTS}

clean:
	mvn -B clean

depclean: clean
	rm -f $(CLASSPATH)

package: depclean $(addprefix kafka-jar-,$(LEGACY_KAFKA_VERSIONS))
	mvn package -DskipTests=true

kafka-jar-%:
	mvn -B -q dependency:copy \
		-Dartifact=org.apache.kafka:kafka-clients:$(*) \
		-DoutputDirectory=target/lib/kafka-clients

FORCE:
docs: FORCE
	mvn javadoc:javadoc

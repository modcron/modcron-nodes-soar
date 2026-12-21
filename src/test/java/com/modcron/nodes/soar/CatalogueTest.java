package com.modcron.nodes.soar;

import static org.assertj.core.api.Assertions.assertThat;

import com.modcron.engine.Engine;
import com.modcron.engine.NodeTypeInfo;
import java.util.List;
import org.junit.jupiter.api.Test;

/** What the configuration window and bots see of every node type of this plugin. */
class CatalogueTest {
  @Test
  void everyNodeTypeIsDescribedAndEveryFieldHasHelp() {
    Engine engine =
        Engine.builder()
            .classPathNodeTypes(false)
            .nodeTypes(
                SoarMessages.class,
                SoarMessageIn.class,
                SoarDatatable.class,
                SoarDatatableIn.class,
                SoarRequest.class,
                SoarBot.class,
                SoarBotIn.class,
                SoarIntegrationBot.class,
                SoarIntegrationGroup.class,
                SoarIntegrationAction.class)
            .build();
    engine.start();
    List<NodeTypeInfo> types;
    try {
      types = engine.monitor().nodeTypes();
    } finally {
      engine.shutdown(java.time.Duration.ZERO);
    }
    assertThat(types).hasSize(10);
    for (NodeTypeInfo t : types) {
      assertThat(t.description()).as(t.id()).isNotBlank();
      assertThat(t.icon()).as(t.id()).isNotBlank();
      assertThat(t.fields()).as(t.id() + " fields").isNotEmpty();
      if (t.kind().equals("processing") || t.id().equals("soar-datatable-in")) {
        assertThat(t.fields()).as(t.id()).anyMatch(f -> f.name().equals("service"));
      }
      for (var f : t.fields()) {
        if (f.help().contains("May use {{path}}")) {
          assertThat(f.templates()).as(t.id() + "." + f.name() + " templates").isTrue();
        }
        assertThat(f.help()).as(t.id() + "." + f.name()).isNotBlank();
        assertThat(f.label()).as(t.id() + "." + f.name()).isNotBlank();
      }
      for (var f : t.fields()) {
        if (f.showWhen() != null && !f.showWhen().isEmpty()) {
          var m = java.util.regex.Pattern.compile("([A-Za-z]+)(!?=)(.+)").matcher(f.showWhen());
          assertThat(m.matches())
              .as(t.id() + "." + f.name() + " showWhen " + f.showWhen())
              .isTrue();
          var other = t.fields().stream().filter(x -> x.name().equals(m.group(1))).findFirst();
          assertThat(other).as(t.id() + "." + f.name() + " names a field").isPresent();
          if (!other.get().options().isEmpty()) {
            for (String v : m.group(3).split("\\|")) {
              assertThat(other.get().options())
                  .as(t.id() + "." + f.name() + " value " + v)
                  .contains(v);
            }
          }
        }
      }
      if (t.id().equals("soar-message-in") || t.id().equals("soar-bot-in")) {
        var l = t.fields().stream().filter(f -> f.name().equals("listener")).findFirst().get();
        assertThat(l.kind()).isEqualTo("listener");
      }
      // The older node types point new flows to the integration nodes; those do not.
      assertThat(Help.OLDER_API).contains("Uses SOAR's earlier API; for new flows use the integration nodes");
      assertThat(t.description().contains(Help.OLDER_API))
          .as(t.id() + " earlier API line")
          .isEqualTo(!t.id().startsWith("soar-integration-"));
      if (t.id().startsWith("soar-integration-")) {
        // The integration nodes send nothing when simulated.
        assertThat(t.description())
            .as(t.id())
            .contains("error output")
            .contains("Simulated, it sends nothing");
      } else if (t.kind().equals("processing")) {
        assertThat(t.description())
            .as(t.id())
            .contains("error output")
            .contains("not safe to simulate");
      } else {
        assertThat(t.description()).as(t.id()).contains("A trigger has no error output");
      }
      // Only the poller can be triggered by hand; the triggers that listen for SOAR cannot.
      assertThat(t.triggerable()).as(t.id()).isEqualTo(t.id().equals("soar-datatable-in"));
      if (t.triggerable()) {
        assertThat(t.description()).contains("Can be triggered by hand: runs one poll now");
      }
    }
  }

  /** The palette: the integration nodes in "SOAR", the seven earlier ones in their own group below it. */
  @Test
  void theEarlierNodesAreInTheirOwnPaletteGroupBelowSoar() {
    Engine engine =
        Engine.builder()
            .classPathNodeTypes(false)
            .nodeTypes(
                SoarMessages.class,
                SoarMessageIn.class,
                SoarDatatable.class,
                SoarDatatableIn.class,
                SoarRequest.class,
                SoarBot.class,
                SoarBotIn.class,
                SoarIntegrationBot.class,
                SoarIntegrationGroup.class,
                SoarIntegrationAction.class)
            .build();
    engine.start();
    List<NodeTypeInfo> types;
    try {
      types = engine.monitor().nodeTypes();
    } finally {
      engine.shutdown(java.time.Duration.ZERO);
    }
    var earlier =
        java.util.Set.of(
            "soar-bot",
            "soar-bot-in",
            "soar-messages",
            "soar-message-in",
            "soar-datatable",
            "soar-datatable-in",
            "soar-request");
    var integration =
        java.util.Set.of("soar-integration-bot", "soar-integration-group", "soar-integration-action");
    assertThat(types).extracting(NodeTypeInfo::id).containsExactlyInAnyOrderElementsOf(
        java.util.stream.Stream.concat(earlier.stream(), integration.stream()).toList());
    for (NodeTypeInfo t : types) {
      assertThat(t.category())
          .as(t.id())
          .isEqualTo(earlier.contains(t.id()) ? "soar-earlier" : "soar");
    }
    var labels = new java.util.LinkedHashMap<String, String>();
    for (var c : Package.getPackage("com.modcron.nodes.soar").getAnnotationsByType(com.modcron.node.NodeCategory.class)) {
      labels.put(c.id(), c.label());
    }
    assertThat(labels).containsOnly(
        java.util.Map.entry("soar", "SOAR"), java.util.Map.entry("soar-earlier", "SOAR (earlier API)"));
    // The palette lists plugin groups A-Z by label: the earlier group comes after "SOAR".
    assertThat(labels.values().stream().sorted().toList())
        .containsExactly("SOAR", "SOAR (earlier API)");
  }

  /**
   * The palette shows the short name where there is one: no two of this plugin's nodes show the
   * same. Every node type the plugin offers is read from the class path, not listed by hand, so a
   * node added later is covered too.
   */
  @Test
  void noTwoNodesShowTheSameNameInThePalette() throws Exception {
    // the node types of the plugin itself (its main classes), found by their annotation
    var mine = new java.util.HashSet<String>();
    var main = java.nio.file.Path.of(SoarBot.class.getProtectionDomain().getCodeSource().getLocation().toURI());
    try (var files = java.nio.file.Files.walk(main.resolve("com/modcron/nodes/soar"), 1)) {
      for (var f : files.toList()) {
        String file = f.getFileName().toString();
        if (!file.endsWith(".class") || file.contains("$")) continue;
        Class<?> c = Class.forName("com.modcron.nodes.soar." + file.substring(0, file.length() - 6));
        var t = c.getAnnotation(com.modcron.node.NodeType.class);
        if (t != null) mine.add(t.id());
      }
    }
    Engine engine = Engine.builder().build();
    engine.start();
    List<NodeTypeInfo> types;
    try {
      types = engine.monitor().nodeTypes().stream().filter(t -> mine.contains(t.id())).toList();
    } finally {
      engine.shutdown(java.time.Duration.ZERO);
    }
    assertThat(types).as("the node types of the plugin found on the class path").hasSameSizeAs(mine);
    assertThat(types.size()).isGreaterThanOrEqualTo(10);
    var shown = new java.util.HashMap<String, String>();
    for (NodeTypeInfo t : types) {
      String name = t.shortName() == null || t.shortName().isBlank() ? t.name() : t.shortName();
      String other = shown.put(name, t.id());
      assertThat(other).as("\"" + name + "\" is shown by " + t.id() + " and by " + other).isNull();
    }
  }
}

package com.modcron.nodes.soar;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.modcron.nodes.soar.FakeSoar.Reply;
import java.util.List;
import java.util.Set;
import org.junit.jupiter.api.Test;
import tools.jackson.databind.JsonNode;

class SoarDatatableTest extends SoarTestBase {
  static SoarDatatable.Config config(String op, java.util.function.Consumer<F> f) {
    F x = new F();
    f.accept(x);
    return new SoarDatatable.Config(
        "soar", op, "tasks", "key", x.n, x.filter, x.sort, x.fields, x.search, x.limit, x.offset,
        x.records, x.update, x.version, null);
  }

  static class F {
    String n = "{{payload[\"#\"]}}";
    String filter, search, update, records = "{{payload}}";
    List<String> sort, fields;
    Integer limit, offset, version;
  }

  static final String ROWS = "/api/public/datatables/tasks/records";

  @Test
  void queryPassesFilterSortFieldsSearchAndPaging() throws Exception {
    soar.on(
        "GET", ROWS, ok("{\"table\":\"tasks\",\"total\":1,\"rows\":[{\"#\":3,\"title\":\"a\"}]}"));
    JsonNode r =
        result(
            new SoarDatatable(),
            config(
                "query",
                f -> {
                  f.filter = "{\"status\":{\"$ne\":\"{{payload.s}}\"}}";
                  f.sort = List.of("-priority", "title");
                  f.fields = List.of("title");
                  f.search = "{{payload.q}}";
                  f.limit = 20;
                  f.offset = 40;
                }),
            "{\"s\":\"done\",\"q\":\"milk\"}");
    assertThat(r.path("rows").get(0).path("#").asInt()).isEqualTo(3);
    var seen = soar.seen.getFirst();
    assertThat(seen.headers().get("authorization")).isEqualTo("Bearer KEY-123");
    assertThat(seen.params())
        .containsEntry("filter", "{\"status\":{\"$ne\":\"done\"}}")
        .containsEntry("sort", "-priority,title")
        .containsEntry("fields", "title")
        .containsEntry("search", "milk")
        .containsEntry("limit", "20")
        .containsEntry("offset", "40");
  }

  @Test
  void getUpdateAndDeleteTakeTheRecordNumberFromThePayload() throws Exception {
    soar.on("GET", ROWS + "/7", ok("{\"#\":7,\"title\":\"x\"}"));
    soar.on("PATCH", ROWS + "/7", ok("{\"op\":\"update\",\"numbers\":[7],\"rows\":[]}"));
    soar.on("DELETE", ROWS + "/7", ok("{\"op\":\"delete\",\"numbers\":[7],\"rows\":[]}"));
    var node = new SoarDatatable();
    assertThat(result(node, config("get", f -> {}), "{\"#\":7}").path("title").asString())
        .isEqualTo("x");
    result(
        node,
        config(
            "update",
            f -> {
              f.update = "{\"status\":\"done\"}";
              f.version = 4;
            }),
        "{\"#\":7}");
    var patch = soar.requests("PATCH", ROWS + "/7").getFirst();
    assertThat(patch.body().path("status").asString()).isEqualTo("done");
    assertThat(patch.params()).containsEntry("expectedVersion", "4");
    assertThat(result(node, config("delete", f -> {}), "{\"#\":7}").path("numbers").get(0).asInt())
        .isEqualTo(7);
  }

  @Test
  void insertSendsAnObjectOrAnArray() throws Exception {
    soar.on("POST", ROWS, ok("{\"op\":\"insert\",\"numbers\":[1],\"rows\":[]}"));
    var node = new SoarDatatable();
    result(node, config("insert", f -> {}), "{\"title\":\"new\"}");
    assertThat(soar.seen.getFirst().body().path("title").asString()).isEqualTo("new");
    result(
        node,
        config("insert", f -> f.records = "{{payload.list}}"),
        "{\"list\":[{\"a\":1},{\"a\":2}]}");
    assertThat(soar.seen.get(1).body()).hasSize(2);
    assertThatThrownBy(() -> result(node, config("insert", f -> f.records = "5"), "{}"))
        .hasMessageContaining("object or an array");
  }

  @Test
  void schemaIsReadWithTheKey() throws Exception {
    soar.on(
        "GET", "/api/public/datatables/tasks/schema", ok("{\"table\":\"tasks\",\"mode\":\"ro\"}"));
    assertThat(result(new SoarDatatable(), config("schema", f -> {}), "{}").path("mode").asString())
        .isEqualTo("ro");
  }

  @Test
  void soarsRefusalsComeThroughWithStatusAndMessage() {
    soar.on("POST", ROWS, Reply.error(403, "this REST key is read-only"));
    soar.on("PATCH", ROWS + "/1", Reply.error(409, "version conflict: record is at version 6"));
    var node = new SoarDatatable();
    assertThatThrownBy(() -> result(node, config("insert", f -> {}), "{\"a\":1}"))
        .hasMessage("SOAR answered 403: this REST key is read-only");
    assertThatThrownBy(
            () -> result(node, config("update", f -> f.update = "{\"a\":2}"), "{\"#\":1}"))
        .hasMessageContaining("409");
  }

  @Test
  void badInputNeverReachesSoar() {
    var node = new SoarDatatable();
    assertThatThrownBy(() -> result(node, config("get", f -> {}), "{}"))
        .hasMessageContaining("no record number");
    assertThatThrownBy(() -> result(node, config("get", f -> {}), "{\"#\":\"abc\"}"))
        .hasMessageContaining("Not a record number");
    assertThatThrownBy(() -> result(node, config("update", f -> {}), "{\"#\":1}"))
        .hasMessageContaining("nothing to update");
    assertThatThrownBy(() -> result(node, config("query", f -> f.filter = "[1]"), "{}"))
        .hasMessageContaining("JSON object");
    assertThatThrownBy(() -> result(node, config("query", f -> f.filter = "{bad"), "{}"))
        .hasMessageContaining("not valid JSON");
    assertThat(soar.seen).isEmpty();
  }

  @Test
  void validates() {
    var node = new SoarDatatable();
    var d = TestHost.draft(false, false, Set.of("key"));
    assertThat(node.validate(config("query", f -> {}), d)).isEmpty();
    assertThat(node.validate(config("update", f -> f.n = ""), d))
        .extracting("field")
        .contains("recordNumber", "update");
    assertThat(node.validate(config("query", f -> f.limit = 0), d))
        .extracting("field")
        .containsExactly("limit");
  }
}

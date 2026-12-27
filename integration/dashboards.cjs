const assert = require("node:assert/strict");
const { test } = require("node:test");

async function grafana(path) {
  // The integration project always creates a fresh, private Grafana volume.
  const response = await fetch("http://grafana:3000/api/" + path, {
    headers: {
      Authorization: "Basic " + Buffer.from("admin:admin").toString("base64"),
    },
    signal: AbortSignal.timeout(10000),
  });
  assert.ok(response.ok, path + " returned " + response.status);
  return response.json();
}

for (const name of ["overview", "delivery", "api", "outbox"]) {
  test("Grafana provisions and queries " + name, async () => {
    const { dashboard, meta } = await grafana(
      "dashboards/uid/eventrelay-" + name,
    );
    assert.equal(meta.provisioned, true);
    assert.equal(meta.folderTitle, "EventRelay");
    assert.ok(dashboard.links.some((link) => link.url?.includes("jaeger")));
    const panels = dashboard.panels.filter((p) => p.type !== "row");
    assert.ok(panels.length);
    for (const panel of panels) {
      assert.equal(panel.datasource.uid, "prometheus");
      const end = Math.floor(Date.now() / 1000);
      let samples = 0;
      for (const target of panel.targets) {
        const params = new URLSearchParams({
          query: target.expr,
          start: end - 600,
          end,
          step: 5,
        });
        const { data } = await grafana(
          "datasources/proxy/uid/prometheus/api/v1/query_range?" + params,
        );
        for (const series of data.result) {
          samples += series.values.filter(([, v]) =>
            Number.isFinite(Number(v)),
          ).length;
        }
      }
      console.log(panel.title, samples, "numeric samples");
      assert.ok(
        samples > 0,
        panel.title + " returned no data during integration traffic",
      );
    }
  });
}

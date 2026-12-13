const http = require("node:http");
const seen = new Set();
http
  .createServer((req, res) => {
    let body = "";
    req.on("data", (c) => (body += c));
    req.on("end", () => {
      if (req.url === "/fail") {
        res.writeHead(503).end();
        return;
      }
      const id = req.headers["idempotency-key"];
      if (!seen.has(id)) {
        seen.add(id);
        console.log("received", id, body);
      }
      res.writeHead(204).end();
    });
  })
  .listen(8080, "0.0.0.0");

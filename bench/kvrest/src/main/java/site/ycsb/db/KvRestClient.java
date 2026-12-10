package site.ycsb.db;

import site.ycsb.ByteArrayByteIterator;
import site.ycsb.ByteIterator;
import site.ycsb.DB;
import site.ycsb.DBException;
import site.ycsb.Status;

import java.io.IOException;
import java.net.URI;
import java.net.URLEncoder;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.HashMap;
import java.util.Map;
import java.util.Set;
import java.util.Vector;

/**
 * YCSB binding for the kv-app REST API (ADR-004).
 * Each YCSB record is stored as one value. The field name is fixed to "field0".
 * Scan is not supported: the store has no range queries (ADR-006 defers sort keys).
 * Property: kvrest.url, e.g. http://44.202.60.0:8080
 */
public class KvRestClient extends DB {
  private static final String TABLE = "usertable";
  private static final String FIELD = "field0";

  private HttpClient http;
  private String base;

  @Override
  public void init() throws DBException {
    base = getProperties().getProperty("kvrest.url", "http://localhost:8080");
    http = HttpClient.newBuilder().connectTimeout(Duration.ofSeconds(5)).build();
    try {
      // Creating a table that already exists is fine; the status is not checked here.
      send("PUT", "/tables/" + enc(TABLE), null);
    } catch (IOException e) {
      throw new DBException(e);
    } catch (InterruptedException e) {
      Thread.currentThread().interrupt();
      throw new DBException(e);
    }
  }

  private HttpResponse<byte[]> send(String method, String path, byte[] body)
      throws IOException, InterruptedException {
    HttpRequest.BodyPublisher pub = body == null
        ? HttpRequest.BodyPublishers.noBody()
        : HttpRequest.BodyPublishers.ofByteArray(body);
    HttpRequest req = HttpRequest.newBuilder(URI.create(base + path))
        .timeout(Duration.ofSeconds(
            method.equals("PUT") || method.equals("DELETE") ? 75 : 10))
        .method(method, pub)
        .build();
    return http.send(req, HttpResponse.BodyHandlers.ofByteArray());
  }

  private static String enc(String s) {
    return URLEncoder.encode(s, StandardCharsets.UTF_8).replace("+", "%20");
  }

  private static String itemPath(String table, String key) {
    return "/tables/" + enc(table) + "/items/" + enc(key);
  }

  private static byte[] valueOf(Map<String, ByteIterator> values) {
    return values.values().iterator().next().toArray();
  }

  @Override
  public Status read(String table, String key, Set<String> fields, Map<String, ByteIterator> result) {
    try {
      HttpResponse<byte[]> r = send("GET", itemPath(table, key), null);
      if (r.statusCode() == 404) {
        return Status.NOT_FOUND;
      }
      if (r.statusCode() != 200) {
        return Status.ERROR;
      }
      if (result != null) {
        result.put(FIELD, new ByteArrayByteIterator(r.body()));
      }
      return Status.OK;
    } catch (IOException e) {
      return Status.ERROR;
    } catch (InterruptedException e) {
      Thread.currentThread().interrupt();
      return Status.ERROR;
    }
  }

  @Override
  public Status scan(String table, String startkey, int recordcount, Set<String> fields,
                     Vector<HashMap<String, ByteIterator>> result) {
    return Status.NOT_IMPLEMENTED;
  }

  @Override
  public Status update(String table, String key, Map<String, ByteIterator> values) {
    return write(table, key, values);
  }

  @Override
  public Status insert(String table, String key, Map<String, ByteIterator> values) {
    return write(table, key, values);
  }

  private Status write(String table, String key, Map<String, ByteIterator> values) {
    try {
      HttpResponse<byte[]> r = send("PUT", itemPath(table, key), valueOf(values));
      return r.statusCode() == 200 ? Status.OK : Status.ERROR;
    } catch (IOException e) {
      return Status.ERROR;
    } catch (InterruptedException e) {
      Thread.currentThread().interrupt();
      return Status.ERROR;
    }
  }

  @Override
  public Status delete(String table, String key) {
    try {
      HttpResponse<byte[]> r = send("DELETE", itemPath(table, key), null);
      return r.statusCode() == 200 ? Status.OK : Status.ERROR;
    } catch (IOException e) {
      return Status.ERROR;
    } catch (InterruptedException e) {
      Thread.currentThread().interrupt();
      return Status.ERROR;
    }
  }
}

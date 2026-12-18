package io.github.emadalblueshi.vertx.s3.impl;

import java.util.ArrayList;
import java.util.Iterator;
import java.util.List;
import java.util.concurrent.atomic.AtomicInteger;

import io.vertx.core.Future;
import io.vertx.core.Promise;
import io.vertx.core.VertxOptions;
import io.vertx.core.http.HttpClientConfig;
import io.vertx.core.net.SocketAddress;
import io.vertx.core.spi.VertxMetricsFactory;
import io.vertx.core.spi.metrics.ClientMetrics;
import io.vertx.core.spi.metrics.HttpClientMetrics;
import io.vertx.core.spi.metrics.PoolMetrics;
import io.vertx.core.spi.metrics.VertxMetrics;
import io.vertx.core.spi.observability.HttpRequest;
import io.vertx.core.spi.observability.HttpResponse;

/**
 * Counts the HTTP client connections opened, still open and closed, and the requests queued for a
 * connection, through Vert.x's metrics SPI. Vert.x reports a connection closed once Netty reports
 * its channel inactive, after it has handed the messages it held for the connection's streams to
 * them, or released them. It queues every request for a connection, whether the pool has one free
 * or not, and creates pool metrics only for clients that have HTTP client metrics.
 */
final class ConnectionCount implements VertxMetricsFactory {
  final AtomicInteger opened = new AtomicInteger();
  final AtomicInteger open = new AtomicInteger();
  /** Completed once no connection is open any more, after one was. */
  final Promise<Void> allClosed = Promise.promise();
  private final Count closed = new Count();
  private final Count queued = new Count();

  /** Completed once {@code count} connections have closed. */
  Future<Void> closed(int count) {
    return closed.reached(count);
  }

  /** Completed once {@code count} requests have been queued for a connection. */
  Future<Void> queued(int count) {
    return queued.reached(count);
  }

  @Override
  public VertxMetrics metrics(VertxOptions options) {
    return new VertxMetrics() {
      @Override
      public HttpClientMetrics<?, ?> createHttpClientMetrics(HttpClientConfig config) {
        return new HttpClientMetrics<Object, Object>() {
          @Override
          public ClientMetrics<Object, HttpRequest, HttpResponse> createEndpointMetrics(SocketAddress remoteAddress,
                                                                                       int maxPoolSize) {
            return new ClientMetrics<Object, HttpRequest, HttpResponse>() {
              @Override
              public void connected() {
                opened.incrementAndGet();
                open.incrementAndGet();
              }

              @Override
              public void disconnected() {
                closed.increment();
                if (open.decrementAndGet() == 0) {
                  allClosed.tryComplete();
                }
              }
            };
          }
        };
      }

      @Override
      public PoolMetrics<?, ?> createPoolMetrics(String type, String name, int maxSize) {
        return "http".equals(type) ? new PoolMetrics<Object, Object>() {
          @Override
          public Object enqueue() {
            queued.increment();
            return null;
          }
        } : null;
      }
    };
  }

  /** A count, and the Futures that complete once it reaches theirs. */
  private static final class Count {
    private final List<Waiter> waiters = new ArrayList<>();
    private int value;

    Future<Void> reached(int count) {
      Promise<Void> reached = Promise.promise();
      synchronized (this) {
        if (value < count) {
          waiters.add(new Waiter(count, reached));
          return reached.future();
        }
      }
      reached.complete();
      return reached.future();
    }

    void increment() {
      List<Promise<Void>> reached = new ArrayList<>();
      synchronized (this) {
        value++;
        for (Iterator<Waiter> it = waiters.iterator(); it.hasNext(); ) {
          Waiter waiter = it.next();
          if (waiter.count <= value) {
            reached.add(waiter.reached);
            it.remove();
          }
        }
      }
      reached.forEach(Promise::complete);
    }
  }

  /** A Future that completes once a count reaches {@code count}. */
  private static final class Waiter {
    final int count;
    final Promise<Void> reached;

    Waiter(int count, Promise<Void> reached) {
      this.count = count;
      this.reached = reached;
    }
  }
}

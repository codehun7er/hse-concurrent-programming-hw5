package edu.hse.concurrency.links;

import java.io.IOException;
import java.net.URI;
import java.time.Duration;
import java.util.List;
import java.util.Objects;
import java.util.Queue;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.Semaphore;
import java.util.concurrent.StructuredTaskScope;
import java.util.concurrent.StructuredTaskScope.Joiner;
import java.util.concurrent.ThreadFactory;

import static edu.hse.concurrency.links.LinkResult.Status.HTTP_ERROR;
import static edu.hse.concurrency.links.LinkResult.Status.IO_ERROR;
import static edu.hse.concurrency.links.LinkResult.Status.OK;

public class LinkCheckerImpl implements LinkChecker {

    private final PageFetcher fetcher;
    private final ThreadFactory threadFactory;

    public LinkCheckerImpl(PageFetcher fetcher) {
        this(fetcher, Thread.ofVirtual().factory());
    }

    public LinkCheckerImpl(PageFetcher fetcher, ThreadFactory threadFactory) {
        this.fetcher = Objects.requireNonNull(fetcher, "fetcher");
        this.threadFactory = Objects.requireNonNull(threadFactory, "threadFactory");
    }

    @Override
    public CheckReport check(CheckRequest request) throws InterruptedException {
        long startedAt = System.nanoTime();
        Objects.requireNonNull(request, "request");
        Traversal traversal = new Traversal(request, startedAt + request.timeout().toNanos());
        return ScopedValue.where(CheckContext.CHECK_ID, request.checkId()).call(traversal::run);
    }

    private static void throwIfInterrupted() throws InterruptedException {
        if (Thread.interrupted()) {
            throw new InterruptedException();
        }
    }

    private final class Traversal {

        private final CheckRequest request;
        private final long deadline;
        private final Semaphore globalPermits;
        private final ConcurrentHashMap<String, Semaphore> hostPermits = new ConcurrentHashMap<>();
        private final Set<URI> seen = ConcurrentHashMap.newKeySet();
        private final ConcurrentHashMap<URI, LinkResult> results = new ConcurrentHashMap<>();
        private volatile boolean timedOut;

        Traversal(CheckRequest request, long deadline) {
            this.request = request;
            this.deadline = deadline;
            this.globalPermits = new Semaphore(request.maxConcurrentRequests());
        }

        CheckReport run() throws InterruptedException {
            List<URI> level = request.startUris();
            seen.addAll(level);
            for (int depth = 0; !level.isEmpty() && !timedOut; depth++) {
                level = visitLevel(level, depth);
            }
            throwIfInterrupted();
            return new CheckReport(timedOut, results);
        }

        private List<URI> visitLevel(List<URI> level, int depth) throws InterruptedException {
            throwIfInterrupted();
            long remaining = deadline - System.nanoTime();
            if (remaining <= 0) {
                timedOut = true;
                return List.of();
            }
            Queue<URI> next = new ConcurrentLinkedQueue<>();
            try (var scope = StructuredTaskScope.open(Joiner.awaitAll(),
                    config -> config.withThreadFactory(threadFactory).withTimeout(Duration.ofNanos(remaining)))) {
                for (URI uri : level) {
                    scope.fork(() -> visit(uri, depth, next));
                }
                scope.join();
            } catch (StructuredTaskScope.TimeoutException e) {
                timedOut = true;
            }
            return List.copyOf(next);
        }

        private void visit(URI uri, int depth, Queue<URI> next) {
            Page page;
            try {
                page = fetchWithinLimits(uri);
            } catch (IOException e) {
                record(uri, new LinkResult(depth, IO_ERROR, null));
                return;
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                return;
            }
            boolean ok = page.statusCode() / 100 == 2;
            if (!record(uri, new LinkResult(depth, ok ? OK : HTTP_ERROR, page.statusCode()))) {
                return;
            }
            if (ok && depth < request.maxDepth()) {
                for (URI link : page.links()) {
                    PageUris.follow(uri, link).ifPresent(target -> {
                        if (seen.add(target)) {
                            next.add(target);
                        }
                    });
                }
            }
        }

        private boolean record(URI uri, LinkResult result) {
            if (System.nanoTime() - deadline >= 0) {
                timedOut = true;
                return false;
            }
            results.put(uri, result);
            return true;
        }

        private Page fetchWithinLimits(URI uri) throws IOException, InterruptedException {
            Semaphore hostPermit = hostPermits.computeIfAbsent(uri.getHost(),
                    host -> new Semaphore(request.maxRequestsPerHost()));
            hostPermit.acquire();
            try {
                globalPermits.acquire();
                try {
                    return fetcher.fetch(uri);
                } finally {
                    globalPermits.release();
                }
            } finally {
                hostPermit.release();
            }
        }
    }
}

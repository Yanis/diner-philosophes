package fr.master.philo.philosopher.zk;

import org.apache.curator.framework.CuratorFramework;
import org.apache.curator.framework.CuratorFrameworkFactory;
import org.apache.curator.retry.RetryOneTime;
import org.apache.curator.test.TestingServer;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicIntegerArray;

import static org.assertj.core.api.Assertions.assertThat;

/** Section 3.4 : verrous ZooKeeper, avec un vrai serveur ZooKeeper en mémoire (curator-test). */
class ZooKeeperForkStrategyTest {

    static TestingServer zk;

    @BeforeAll
    static void start() throws Exception {
        zk = new TestingServer(true);
    }

    @AfterAll
    static void stop() throws Exception {
        zk.close();
    }

    static CuratorFramework newClient() {
        CuratorFramework c = CuratorFrameworkFactory.newClient(zk.getConnectString(), 5000, 3000, new RetryOneTime(100));
        c.start();
        return c;
    }

    @Test
    @DisplayName("5 philosophes (5 clients ZooKeeper) en concurrence : exclusion mutuelle et pas d'interblocage")
    void concurrence() throws Exception {
        int n = 5;
        AtomicIntegerArray user = new AtomicIntegerArray(n);
        for (int f = 0; f < n; f++) user.set(f, -1);
        AtomicInteger violations = new AtomicInteger();
        ExecutorService pool = Executors.newFixedThreadPool(n);
        List<Future<?>> fs = new ArrayList<>();
        List<CuratorFramework> clients = new ArrayList<>();
        for (int i = 0; i < n; i++) {
            CuratorFramework c = newClient();
            clients.add(c);
            final int me = i;
            ZooKeeperForkStrategy s = new ZooKeeperForkStrategy(c);
            fs.add(pool.submit(() -> {
                List<Integer> forks = List.of(me, (me + 1) % n);   // P4 veut (4,0) : pris dans l'ordre 0 puis 4
                for (int meal = 0; meal < 10; meal++) {
                    s.acquire(forks);
                    for (int f : forks) if (!user.compareAndSet(f, -1, me)) violations.incrementAndGet();
                    Thread.sleep(2);
                    for (int f : forks) user.compareAndSet(f, me, -1);
                    s.release(forks);
                }
                return null;
            }));
        }
        for (Future<?> f : fs) f.get(60, TimeUnit.SECONDS);   // TimeoutException = interblocage
        pool.shutdown();
        clients.forEach(CuratorFramework::close);
        assertThat(violations.get()).isZero();
    }

    @Test
    @DisplayName("Panne : si un philosophe meurt avec une fourchette, ZooKeeper la libère (nœud éphémère)")
    void lockLibereSiLeClientMeurt() throws Exception {
        CuratorFramework a = newClient();
        CuratorFramework b = newClient();
        ZooKeeperForkStrategy pa = new ZooKeeperForkStrategy(a);
        ZooKeeperForkStrategy pb = new ZooKeeperForkStrategy(b);
        pa.acquire(List.of(0, 1));
        CompletableFuture<Void> bEats = CompletableFuture.runAsync(() -> {
            try {
                pb.acquire(List.of(1, 2));
                pb.release(List.of(1, 2));   // même thread que acquire (exigé par Curator)
            } catch (InterruptedException e) {
                throw new RuntimeException(e);
            }
        });
        Thread.sleep(300);
        assertThat(bEats).isNotDone();          // B attend F1
        a.close();                               // A "plante" sans rendre ses fourchettes
        bEats.get(10, TimeUnit.SECONDS);        // B finit par l'obtenir
        b.close();
    }
}

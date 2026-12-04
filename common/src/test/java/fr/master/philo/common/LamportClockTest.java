package fr.master.philo.common;

import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;

class LamportClockTest {

    @Test
    void tickIncrementeDeUn() {
        LamportClock c = new LamportClock();
        assertThat(c.tick()).isEqualTo(1);
        assertThat(c.tick()).isEqualTo(2);
    }

    @Test
    void receptionPrendLeMaxPlusUn() {
        LamportClock c = new LamportClock(3);
        assertThat(c.onReceive(10)).isEqualTo(11);   // message venant du "futur" : on rattrape
        assertThat(c.onReceive(2)).isEqualTo(12);    // message ancien : on avance quand même de 1
    }

    @Test
    void lHorlogeEstSureEnConcurrence() throws Exception {
        LamportClock c = new LamportClock();
        List<Thread> threads = new ArrayList<>();
        for (int t = 0; t < 8; t++) {
            Thread th = new Thread(() -> { for (int i = 0; i < 10_000; i++) c.tick(); });
            threads.add(th);
            th.start();
        }
        for (Thread th : threads) th.join();
        assertThat(c.get()).isEqualTo(80_000); // aucune incrémentation perdue
    }
}

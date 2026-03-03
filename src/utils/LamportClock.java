package utils;

import java.util.concurrent.atomic.AtomicLong;

public class LamportClock {
    private final AtomicLong clock;

    public LamportClock() {
        this.clock = new AtomicLong(0L);
    }

    public long internalEvent(){
        return clock.incrementAndGet();
    }

    public long sendEvent(){
        return clock.incrementAndGet();
    }

    public long receiveEvent(long timestamp){
        return clock.updateAndGet(current -> Math.max(current, timestamp) + 1L);
    }

    public long getClock(){
        return clock.get();
    }
}


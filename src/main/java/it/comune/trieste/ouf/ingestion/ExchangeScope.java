package it.comune.trieste.ouf.ingestion;

import java.util.function.Supplier;

/** Synchronous policy selection only. Carries neither credentials nor authorization. */
final class ExchangeScope {
  private static final ThreadLocal<Boolean> ACTIVE=new ThreadLocal<>();
  private ExchangeScope(){}
  static boolean active(){return ACTIVE.get()!=null;}
  static <T> T run(boolean enabled,Supplier<T> action){
    if(!enabled || active())return action.get();
    ACTIVE.set(true);
    try{return action.get();}finally{ACTIVE.remove();}
  }
}

package org.wiki.source.logging;

import java.lang.annotation.ElementType;
import java.lang.annotation.Retention;
import java.lang.annotation.RetentionPolicy;
import java.lang.annotation.Target;

/**
 * Put on a controller method to log its streams.
 */
@Target(ElementType.METHOD)
@Retention(RetentionPolicy.RUNTIME)
public @interface StreamLog {
    
    String value();                  // name shown in the logs

    boolean items() default false;   // also log every produce and consume
}


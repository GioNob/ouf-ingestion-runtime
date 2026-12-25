package it.comune.trieste.ouf.ingestion;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.Mockito.*;

import com.fasterxml.jackson.databind.ObjectMapper;
import java.time.Duration;
import org.junit.jupiter.api.Test;
import org.springframework.boot.convert.ApplicationConversionService;
import org.springframework.boot.test.context.runner.ApplicationContextRunner;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.scheduling.annotation.*;
import org.springframework.scheduling.config.IntervalTask;
import org.springframework.transaction.PlatformTransactionManager;

class RunRecoveryProbeTest {
  @EnableScheduling static class Scheduling {}
  private final ApplicationContextRunner context=new ApplicationContextRunner()
      .withInitializer(c->c.getBeanFactory().setConversionService(ApplicationConversionService.getSharedInstance()))
      .withBean(JdbcClient.class,()->mock(JdbcClient.class)).withBean(ObjectMapper.class)
      .withBean(PlatformTransactionManager.class,()->mock(PlatformTransactionManager.class))
      .withUserConfiguration(Scheduling.class,RunRecoveryProbe.class);

  @Test void theProbeFollowsTheActivationSwitchAndItsPace(){
    context.run(c->assertThat(c).doesNotHaveBean(RunRecoveryProbe.class));
    context.withPropertyValues("ouf.ingestion.activation.enabled=true","ouf.ingestion.recovery.probe-poll=PT7M").run(c->{
      assertThat(c).hasSingleBean(RunRecoveryProbe.class);
      var tasks=c.getBean(ScheduledAnnotationBeanPostProcessor.class).getScheduledTasks();
      assertThat(tasks).singleElement().satisfies(task->
          assertThat(((IntervalTask)task.getTask()).getIntervalDuration()).isEqualTo(Duration.ofMinutes(7)));
    });
    context.withPropertyValues("ouf.ingestion.activation.enabled=true","ouf.ingestion.recovery.probe-interval=PT0S")
        .run(c->assertThat(c).hasFailed());
  }
}

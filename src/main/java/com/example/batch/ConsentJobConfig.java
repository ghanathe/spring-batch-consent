package com.example.batch;

import org.springframework.batch.item.ExecutionContext;
import org.springframework.batch.core.Job;
import org.springframework.batch.core.Step;
import org.springframework.batch.core.configuration.annotation.EnableBatchProcessing;
import org.springframework.batch.core.job.builder.JobBuilder;
import org.springframework.batch.core.repository.JobRepository;
import org.springframework.batch.core.step.builder.StepBuilder;
import org.springframework.batch.core.configuration.annotation.StepScope;
import org.springframework.batch.core.partition.support.Partitioner;
import org.springframework.batch.item.ItemProcessor;
import org.springframework.batch.item.ItemReader;
import org.springframework.batch.item.ItemWriter;
import org.springframework.batch.item.database.builder.JdbcBatchItemWriterBuilder;
import org.springframework.batch.item.database.builder.JdbcCursorItemReaderBuilder;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.datasource.DriverManagerDataSource;
import org.springframework.transaction.PlatformTransactionManager;

import javax.sql.DataSource;
import java.sql.ResultSet;
import java.time.LocalDateTime;
import java.util.HashMap;
import java.util.Map;

@Configuration
@EnableBatchProcessing
public class ConsentJobConfig {

    @Bean(name = "termsDataSource")
    public DataSource termsDataSource() {
        DriverManagerDataSource dataSource = new DriverManagerDataSource();
        dataSource.setDriverClassName("com.mysql.cj.jdbc.Driver");
        dataSource.setUrl(System.getenv("TERMS_DATASOURCE_URL"));
        dataSource.setUsername(System.getenv("TERMS_DATASOURCE_USERNAME"));
        dataSource.setPassword(System.getenv("TERMS_DATASOURCE_PASSWORD"));
        return dataSource;
    }

    @Bean(name = "consentDataSource")
    public DataSource consentDataSource() {
        DriverManagerDataSource dataSource = new DriverManagerDataSource();
        dataSource.setDriverClassName("com.mysql.cj.jdbc.Driver");
        dataSource.setUrl(System.getenv("CONSENT_DATASOURCE_URL"));
        dataSource.setUsername(System.getenv("CONSENT_DATASOURCE_USERNAME"));
        dataSource.setPassword(System.getenv("CONSENT_DATASOURCE_PASSWORD"));
        return dataSource;
    }

    @Bean(name = "jobRepositoryDataSource")
    public DataSource jobRepositoryDataSource() {
        DriverManagerDataSource dataSource = new DriverManagerDataSource();
        dataSource.setDriverClassName("com.mysql.cj.jdbc.Driver");
        dataSource.setUrl(System.getenv("JOB_REPOSITORY_DATASOURCE_URL"));
        dataSource.setUsername(System.getenv("JOB_REPOSITORY_DATASOURCE_USERNAME"));
        dataSource.setPassword(System.getenv("JOB_REPOSITORY_DATASOURCE_PASSWORD"));
        return dataSource;
    }

    // DTO for terms and conditions record
    public static class TermsRecord {
        private Long customerId;
        private LocalDateTime acceptanceDate;

        public Long getCustomerId() { return customerId; }
        public void setCustomerId(Long customerId) { this.customerId = customerId; }
        public LocalDateTime getAcceptanceDate() { return acceptanceDate; }
        public void setAcceptanceDate(LocalDateTime acceptanceDate) { this.acceptanceDate = acceptanceDate; }
    }

    // DTO for consent record
    public static class ConsentRecord {
        private Long customerId;
        private LocalDateTime createDate;

        public Long getCustomerId() { return customerId; }
        public void setCustomerId(Long customerId) { this.customerId = customerId; }
        public LocalDateTime getCreateDate() { return createDate; }
        public void setCreateDate(LocalDateTime createDate) { this.createDate = createDate; }
    }

    @Bean
    @StepScope
    public ItemReader<TermsRecord> reader(@Qualifier("termsDataSource") DataSource termsDataSource,
                                         @Value("#{stepExecutionContext['minValue']}") Long minValue,
                                         @Value("#{stepExecutionContext['maxValue']}") Long maxValue) {
        return new JdbcCursorItemReaderBuilder<TermsRecord>()
                .dataSource(termsDataSource)
                .name("termsReader")
                .sql("SELECT customer_id, acceptance_date FROM terms_conditions WHERE customer_id >= ? AND customer_id < ?")
                .preparedStatementSetter((ps) -> {
                    ps.setLong(1, minValue);
                    ps.setLong(2, maxValue);
                })
                .rowMapper((ResultSet rs, int rowNum) -> {
                    TermsRecord record = new TermsRecord();
                    record.setCustomerId(rs.getLong("customer_id"));
                    record.setAcceptanceDate(rs.getTimestamp("acceptance_date").toLocalDateTime());
                    return record;
                })
                .build();
    }

    @Bean
    public ItemProcessor<TermsRecord, ConsentRecord> processor(@Qualifier("consentDataSource") DataSource consentDataSource) {
        JdbcTemplate jdbcTemplate = new JdbcTemplate(consentDataSource);
        return termsRecord -> {
            Integer count = jdbcTemplate.queryForObject(
                    "SELECT COUNT(*) FROM data_sharing_consent WHERE customer_id = ?",
                    Integer.class, termsRecord.getCustomerId());
            if (count == 0) {
                ConsentRecord consentRecord = new ConsentRecord();
                consentRecord.setCustomerId(termsRecord.getCustomerId());
                consentRecord.setCreateDate(termsRecord.getAcceptanceDate());
                return consentRecord;
            }
            return null;
        };
    }

    @Bean
    public ItemWriter<ConsentRecord> writer(@Qualifier("consentDataSource") DataSource consentDataSource) {
        return new JdbcBatchItemWriterBuilder<ConsentRecord>()
                .dataSource(consentDataSource)
                .sql("INSERT INTO data_sharing_consent (customer_id, create_date) VALUES (:customerId, :createDate) ON DUPLICATE KEY UPDATE customer_id = customer_id")
                .beanMapped()
                .build();
    }

    @Bean
    public Partitioner partitioner() {
        return new CustomerIdRangePartitioner();
    }

    public static class CustomerIdRangePartitioner implements Partitioner {
        @Override
        public Map<String, ExecutionContext> partition(int gridSize) {
            Map<String, ExecutionContext> result = new HashMap<>();
            long min = 1L;
            long max = 10_000_000L; // 10 million records
            long targetSize = (max - min) / gridSize + 1;

            long start = min;
            for (int i = 0; i < gridSize; i++) {
                long end = Math.min(start + targetSize - 1, max);
                ExecutionContext context = new ExecutionContext();
                context.putLong("minValue", start);
                context.putLong("maxValue", end);
                result.put("partition" + i, context);
                start = end + 1;
            }
            return result;
        }
    }

    @Bean
    public Step partitionStep(JobRepository jobRepository,
                             PlatformTransactionManager transactionManager,
                             @Qualifier("termsDataSource") DataSource termsDataSource,
                             @Qualifier("consentDataSource") DataSource consentDataSource) {
        return new StepBuilder("partitionStep", jobRepository)
                .<TermsRecord, ConsentRecord>chunk(1000, transactionManager)
                .reader(reader(termsDataSource, null, null))
                .processor(processor(consentDataSource))
                .writer(writer(consentDataSource))
                .faultTolerant()
                .retry(Exception.class)
                .retryLimit(3)
                .skip(Exception.class)
                .skipLimit(100)
                .build();
    }

    @Bean
    public Step masterStep(JobRepository jobRepository,
                          PlatformTransactionManager transactionManager,
                          @Qualifier("termsDataSource") DataSource termsDataSource,
                          @Qualifier("consentDataSource") DataSource consentDataSource) {
        return new StepBuilder("masterStep", jobRepository)
                .partitioner(partitionStep(jobRepository, transactionManager, termsDataSource, consentDataSource).getName(), partitioner())
                .step(partitionStep(jobRepository, transactionManager, termsDataSource, consentDataSource))
                .gridSize(10)
                .build();
    }

    @Bean
    public Job consentJob(JobRepository jobRepository,
    PlatformTransactionManager transactionManager,
                         @Qualifier("termsDataSource") DataSource termsDataSource,
                         @Qualifier("consentDataSource") DataSource consentDataSource) {
        return new JobBuilder("consentJob", jobRepository)
                .start(masterStep(jobRepository, transactionManager, termsDataSource, consentDataSource))
                .build();
    }
}
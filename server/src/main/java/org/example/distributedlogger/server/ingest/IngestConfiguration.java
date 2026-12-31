package org.example.distributedlogger.server.ingest;

import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.context.annotation.Configuration;
import org.springframework.web.servlet.config.annotation.InterceptorRegistry;
import org.springframework.web.servlet.config.annotation.WebMvcConfigurer;

@Configuration
@EnableConfigurationProperties(IngestProperties.class)
class IngestConfiguration implements WebMvcConfigurer {

    private final IngestProperties properties;

    IngestConfiguration(IngestProperties properties) {
        this.properties = properties;
    }

    @Override
    public void addInterceptors(InterceptorRegistry registry) {
        registry.addInterceptor(new BodySizeInterceptor(properties.maxBodySize())).addPathPatterns("/logs");
    }

}

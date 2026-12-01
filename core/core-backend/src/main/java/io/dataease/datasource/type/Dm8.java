package io.dataease.datasource.type;

import io.dataease.datasource.security.JdbcUrlSecurityPolicy;
import io.dataease.exception.DEException;
import io.dataease.extensions.datasource.vo.DatasourceConfiguration;
import org.apache.commons.lang3.StringUtils;
import org.springframework.stereotype.Component;

import java.util.regex.Pattern;

@Component(Dm8.TYPE)
public class Dm8 extends DatasourceConfiguration {

    public static final String TYPE = "dm8";
    private static final Pattern HOST = Pattern.compile("(?:[A-Za-z0-9._-]+|\\[[0-9A-Fa-f:]+\\])");

    @Override
    public String getDriver() {
        return JdbcUrlSecurityPolicy.trustedDriverClass(TYPE);
    }

    @Override
    public String getJdbc() {
        if ((StringUtils.isNotBlank(getUrlType()) && !"hostName".equals(getUrlType()))
                || StringUtils.isNotBlank(getExtraParams())) {
            DEException.throwException("DM8 requires a host and port without extra JDBC parameters");
        }
        String host = StringUtils.trimToEmpty(getHost());
        Integer port = getPort();
        if (!HOST.matcher(host).matches() || port == null || port < 1 || port > 65535) {
            DEException.throwException("Invalid DM8 host or port");
        }
        String jdbc = "jdbc:dm://" + StringUtils.trimToEmpty(getLHost()) + ":" + getLPort();
        return JdbcUrlSecurityPolicy.validate(TYPE, getDriver(), jdbc, null);
    }
}

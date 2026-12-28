package hu.blackbelt.judo.runtime.core.export;

import hu.blackbelt.judo.dao.api.Payload;
import hu.blackbelt.judo.meta.asm.runtime.AsmModel;
import hu.blackbelt.judo.runtime.core.dispatcher.Export;

import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.time.ZoneId;
import java.util.List;
import java.util.Locale;

public class JxlsExport implements Export {

    private final ZoneId zoneId;

    public JxlsExport() {
        this(ZoneId.systemDefault());
    }

    /**
     * @param zoneId time zone of the exported timestamps
     */
    public JxlsExport(ZoneId zoneId) {
        this.zoneId = zoneId;
    }

    @Override
    public void exportToOutputStream(OutputStream output, String type, List<Payload> list, List<String> attributes, Class clazz, Locale locale) {
        throw new UnsupportedOperationException("Not implemented");
    }

    @Override
    public void exportToOutputStream(OutputStream output, String type, List<Payload> list, List<String> attributes, AsmModel asmModel, String fqName, Locale locale) throws IOException {
        JxlExportUtil.createExcelExport(asmModel, fqName.substring(fqName.lastIndexOf('.') + 1), output, list, JxlExportUtil.getAttributesFromModel(asmModel, fqName), attributes, zoneId);
    }

    @Override
    public InputStream exportToInputStream(String type, List<Payload> list, List<String> attributes, OutputStream output, Class clazz, Locale locale) {
        throw new UnsupportedOperationException("Not implemented");
    }

    @Override
    public InputStream exportToInputStream(String type, List<Payload> list, List<String> attributes, OutputStream output, AsmModel asmModel, String fqName, Locale locale) throws IOException {
        return JxlExportUtil.createExcelExportToInputStream(asmModel, fqName.substring(fqName.lastIndexOf('.') + 1), output, list, JxlExportUtil.getAttributesFromModel(asmModel, fqName), attributes, zoneId);
    }
}

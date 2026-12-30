package hu.blackbelt.judo.runtime.core.export;


import hu.blackbelt.judo.dao.api.Payload;
import hu.blackbelt.judo.meta.asm.runtime.AsmModel;
import org.apache.poi.ss.usermodel.Cell;
import org.apache.poi.ss.usermodel.Row;
import org.apache.poi.ss.usermodel.Workbook;
import org.apache.poi.ss.usermodel.WorkbookFactory;
import org.eclipse.emf.ecore.EClassifier;
import org.eclipse.emf.ecore.EcorePackage;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.time.ZoneId;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.stream.IntStream;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;

class JxlExportUtilTest {

    private final AsmModel model = AsmModel.buildAsmModel().build();

    private static List<String> names(final int count) {
        return IntStream.range(0, count).mapToObj(i -> "attribute" + i).toList();
    }

    private static Map<String, EClassifier> types(final List<String> names) {
        final Map<String, EClassifier> types = new HashMap<>();
        names.forEach(name -> types.put(name, EcorePackage.Literals.ESTRING));
        return types;
    }

    private static List<Payload> records(final List<String> names, final int count) {
        return IntStream.range(0, count).mapToObj(row -> {
            final Payload payload = Payload.empty();
            names.forEach(name -> payload.put(name, name + " of " + row));
            return payload;
        }).toList();
    }

    private List<List<String>> export(final List<String> attributes, final List<String> exported, final int records) throws IOException {
        final List<List<String>> rows = new ArrayList<>();
        try (InputStream excel = JxlExportUtil.createExcelExportToInputStream(model, "Order", null, records(attributes, records), types(attributes), exported, ZoneId.of("UTC"));
             Workbook workbook = WorkbookFactory.create(excel)) {
            for (Row row : workbook.getSheet("Order")) {
                final List<String> cells = new ArrayList<>();
                for (Cell cell : row) {
                    cells.add(cell.getStringCellValue());
                }
                if (!cells.isEmpty()) {
                    rows.add(cells);
                }
            }
        }
        return rows;
    }

    /** JNG-6549: Z is the 26th column, ZZ the 702nd. */
    @ParameterizedTest
    @ValueSource(ints = {1, 25, 26, 27, 40, 52, 53, 703})
    void everyColumnHasItsValues(final int count) throws IOException {
        final List<String> names = names(count);

        assertEquals(List.of(names, names.stream().map(name -> name + " of 0").toList(), names.stream().map(name -> name + " of 1").toList()), export(names, names, 2));
    }

    @Test
    void onlyTheNamedAttributesAreExportedInTheirOrder() throws IOException {
        assertEquals(List.of(List.of("attribute29", "attribute3"), List.of("attribute29 of 0", "attribute3 of 0")),
                export(names(30), List.of("attribute29", "notAnAttribute", "attribute3"), 1));
    }

    @Test
    void emptyListHasOnlyTitles() throws IOException {
        assertEquals(List.of(names(30)), export(names(30), names(30), 0));
    }

    @Test
    void withoutAttributesTheFileIsStillValid() throws IOException {
        assertEquals(List.of(), export(names(3), List.of(), 2));
    }

    @Test
    void contentIsAlsoWrittenToTheGivenStream() throws IOException {
        final List<String> names = names(3);
        final ByteArrayOutputStream copy = new ByteArrayOutputStream();
        try (InputStream excel = JxlExportUtil.createExcelExportToInputStream(model, "Order", copy, records(names, 1), types(names), names)) {
            assertArrayEquals(excel.readAllBytes(), copy.toByteArray());
        }
        WorkbookFactory.create(new ByteArrayInputStream(copy.toByteArray())).close();
    }
}

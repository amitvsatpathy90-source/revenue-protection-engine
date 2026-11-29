package io.rpe.ingest;

import com.tngtech.archunit.core.domain.JavaClass;
import com.tngtech.archunit.core.domain.JavaClasses;
import com.tngtech.archunit.core.domain.JavaCodeUnit;
import com.tngtech.archunit.core.domain.TryCatchBlock;
import com.tngtech.archunit.core.importer.ClassFileImporter;
import com.tngtech.archunit.core.importer.ImportOption;
import com.tngtech.archunit.lang.ArchCondition;
import com.tngtech.archunit.lang.ConditionEvents;
import com.tngtech.archunit.lang.SimpleConditionEvent;
import io.rpe.ingest.config.BoundaryHandler;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;

import static com.tngtech.archunit.lang.syntax.ArchRuleDefinition.classes;

/**
 * ArchUnit guards for rpe-ingest-service.
 */
class IngestArchTest {

    private static JavaClasses classes;

    @BeforeAll
    static void importClasses() {
        classes = new ClassFileImporter().withImportOption(ImportOption.Predefined.DO_NOT_INCLUDE_TESTS)
                .importPackages("io.rpe.ingest");
    }

    /**
     * ADR-21: broad catch only inside @BoundaryHandler code units.
     */
    @Test
    void broadCatchOnlyInBoundaryHandlers() {
        classes().should(onlyCatchBroadlyInsideBoundaryHandlers()).check(classes);
    }

    private static ArchCondition<JavaClass> onlyCatchBroadlyInsideBoundaryHandlers() {
        return new ArchCondition<>("catch Exception only inside @BoundaryHandler code units") {
            @Override
            public void check(JavaClass clazz, ConditionEvents events) {
                boolean classMarked = clazz.isAnnotatedWith(BoundaryHandler.class);
                for (JavaCodeUnit unit : clazz.getCodeUnits()) {
                    boolean marked = classMarked || unit.isAnnotatedWith(BoundaryHandler.class);
                    for (TryCatchBlock block : unit.getTryCatchBlocks()) {
                        // Exception only: try-with-resources emits a synthetic Throwable catch
                        boolean broad = block.getCaughtThrowables().stream().map(JavaClass::getName)
                                .anyMatch("java.lang.Exception"::equals);
                        if (broad && !marked) {
                            events.add(SimpleConditionEvent.violated(unit,
                                    "broad catch (Exception) without @BoundaryHandler at " +
                                            block.getSourceCodeLocation()));
                        }
                    }
                }
            }
        };
    }
}

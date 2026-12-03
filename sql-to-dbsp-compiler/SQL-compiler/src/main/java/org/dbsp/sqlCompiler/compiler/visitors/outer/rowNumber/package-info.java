/**
 * Passes that replace ROW_NUMBER operators by map_index operators, and the analyses that find
 * such operators.
 */

@ParametersAreNonnullByDefault
@FieldsAreNonnullByDefault
@MethodsAreNonnullByDefault
package org.dbsp.sqlCompiler.compiler.visitors.outer.rowNumber;

import org.dbsp.util.FieldsAreNonnullByDefault;
import org.dbsp.util.MethodsAreNonnullByDefault;

import javax.annotation.ParametersAreNonnullByDefault;

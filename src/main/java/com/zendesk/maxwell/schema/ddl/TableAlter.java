package com.zendesk.maxwell.schema.ddl;

import java.util.*;

import com.zendesk.maxwell.filtering.Filter;
import com.zendesk.maxwell.schema.Database;
import com.zendesk.maxwell.schema.Schema;
import com.zendesk.maxwell.schema.Table;
import com.zendesk.maxwell.schema.columndef.StringColumnDef;
import com.zendesk.maxwell.CaseSensitivity;

public class TableAlter extends SchemaChange {
	public String database;
	public String table;
	public ArrayList<ColumnMod> columnMods;
	public String newTableName;
	public String newDatabase;

	public String convertCharset;
	public String defaultCharset;
	public List<String> pks;
	String primaryKeyIfNotExists;

	public TableAlter(String database, String table) {
		this.database = database;
		this.table = table;
		this.columnMods = new ArrayList<>();
	}

	@Override
	public String toString() {
		return "TableAlter<database: " + database + ", table:" + table + ">";
	}

	@Override
	public ResolvedTableAlter resolve(Schema schema) throws InvalidSchemaError {
		Database database = schema.findDatabaseOrThrow(this.database);
		Table oldTable = database.findTableOrThrow(this.table);

		Table table = oldTable.copy();

		if ( newTableName != null && newDatabase != null ) {
			schema.findDatabaseOrThrow(this.newDatabase);

			if ( schema.getCaseSensitivity() == CaseSensitivity.CONVERT_TO_LOWER )
				newTableName = newTableName.toLowerCase();

			table.name = newTableName;
			table.database = newDatabase;
		}

		List<DeferredPositionUpdate> deferred = new ArrayList<>();
		for (ColumnMod mod : columnMods) {
			// MariaDB evaluates IF EXISTS before applying any clauses in the ALTER.
			if ( mod instanceof ChangeColumnMod && ((ChangeColumnMod) mod).ifExists
					&& oldTable.findColumn(mod.name) == null )
				continue;

			mod.apply(table, deferred);
		}

		for ( DeferredPositionUpdate def : deferred ) {
			table.moveColumn(def.column, def.position);
		}

		if ( convertCharset != null ) {
			for ( StringColumnDef sc : table.getStringColumns() ) {
				if (sc.getCharset() == null || !sc.getCharset().toLowerCase().equals("binary") ) {
					table.replaceColumn(sc.getPos(), sc.withCharset(convertCharset));
				}
			}
		}

		if ( this.pks != null ) {
			table.setPKList(this.pks);
		} else if ( primaryKeyIfNotExists != null && oldTable.getPKList().isEmpty()
				&& table.findColumn(primaryKeyIfNotExists) != null ) {
			table.setPKList(Collections.singletonList(primaryKeyIfNotExists));
		}

		if ( this.defaultCharset != null )
			table.charset = this.defaultCharset;

		table.setDefaultColumnCharsets();

		return new ResolvedTableAlter(this.database, this.table, oldTable, table);
	}

	@Override
	public boolean isBlacklisted(Filter filter) {
		if ( filter == null ) {
			return false;
		} else {
			return filter.isTableBlacklisted(this.database, this.table);
		}
	}
}

/*-
 * #%L
 * HAPI FHIR JPA Server
 * %%
 * Copyright (C) 2014 - 2025 Smile CDR, Inc.
 * %%
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *      http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 * #L%
 */
package ca.uhn.fhir.jpa.dao.index;

import ca.uhn.fhir.context.FhirContext;
import ca.uhn.fhir.i18n.Msg;
import ca.uhn.fhir.jpa.api.config.JpaStorageSettings;
import ca.uhn.fhir.jpa.cache.ISearchParamIdentityCacheSvc;
import ca.uhn.fhir.jpa.dao.BaseHapiFhirDao;
import ca.uhn.fhir.jpa.dao.data.IResourceIndexedComboStringUniqueDao;
import ca.uhn.fhir.jpa.model.entity.BaseResourceIndex;
import ca.uhn.fhir.jpa.model.entity.BaseResourceIndexedSearchParam;
import ca.uhn.fhir.jpa.model.entity.IndexedSearchParamIdentity;
import ca.uhn.fhir.jpa.model.entity.PartitionablePartitionId;
import ca.uhn.fhir.jpa.model.entity.ResourceIndexedComboStringUnique;
import ca.uhn.fhir.jpa.model.entity.ResourceIndexedComboTokenNonUnique;
import ca.uhn.fhir.jpa.model.entity.ResourceIndexedSearchParamCoords;
import ca.uhn.fhir.jpa.model.entity.ResourceIndexedSearchParamDate;
import ca.uhn.fhir.jpa.model.entity.ResourceIndexedSearchParamNumber;
import ca.uhn.fhir.jpa.model.entity.ResourceIndexedSearchParamQuantity;
import ca.uhn.fhir.jpa.model.entity.ResourceIndexedSearchParamQuantityNormalized;
import ca.uhn.fhir.jpa.model.entity.ResourceIndexedSearchParamString;
import ca.uhn.fhir.jpa.model.entity.ResourceIndexedSearchParamToken;
import ca.uhn.fhir.jpa.model.entity.ResourceIndexedSearchParamUri;
import ca.uhn.fhir.jpa.model.entity.ResourceLink;
import ca.uhn.fhir.jpa.model.entity.ResourceTable;
import ca.uhn.fhir.jpa.model.entity.StorageSettings;
import ca.uhn.fhir.jpa.searchparam.extractor.ResourceIndexedSearchParams;
import ca.uhn.fhir.jpa.sp.SearchParamIdentityCacheSvcImpl;
import ca.uhn.fhir.jpa.util.AddRemoveCount;
import ca.uhn.fhir.rest.server.exceptions.ResourceVersionConflictException;
import com.google.common.annotations.VisibleForTesting;
import jakarta.annotation.Nullable;
import jakarta.persistence.EntityManager;
import jakarta.persistence.PersistenceContext;
import jakarta.persistence.PersistenceContextType;
import jakarta.persistence.PersistenceUnit;
import org.hibernate.Session;
import org.hibernate.dialect.Dialect;
import org.hibernate.engine.spi.SessionFactoryImplementor;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.InitializingBean;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.stereotype.Service;

import java.io.Reader;
import java.io.StringReader;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Date;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.stream.Collectors;

@Service
public class DaoSearchParamSynchronizer implements InitializingBean {

	private static final Logger ourLog = LoggerFactory.getLogger(DaoSearchParamSynchronizer.class);

	// Whether PostgreSQL COPY FROM is available (cached detection result)
	private volatile Boolean myPostgresCopyAvailable = null;

	// TransactionDetails keys for batch processing mode
	private static final String XACT_BATCH_MODE = "BATCH_MODE_ENABLED";
	private static final String XACT_PENDING_BATCHES = "PENDING_BATCHES";

	@PersistenceContext(type = PersistenceContextType.TRANSACTION)
	protected EntityManager myEntityManager;

	@PersistenceUnit
	private jakarta.persistence.EntityManagerFactory myEntityManagerFactory;

	@Autowired
	private JpaStorageSettings myStorageSettings;

	@Autowired
	private IResourceIndexedComboStringUniqueDao myResourceIndexedCompositeStringUniqueDao;

	@Autowired
	private ISearchParamIdentityCacheSvc mySearchParamIdentityCacheSvc;

	@Autowired
	private FhirContext myFhirContext;

	/**
	 * Force initialization at startup (most stable approach).
	 * This method is called after Spring Bean initialization is complete.
	 * At this point, DataSource is ready, and lazy problems will not be thrown again.
	 */
	@Override
	public void afterPropertiesSet() {
		// Force a check once after Spring Bean initialization is complete
		// This ensures the check happens at startup, not during first POST request
		isPostgresCopyAvailable();
	}

	public AddRemoveCount synchronizeSearchParamsToDatabase(
			ResourceIndexedSearchParams theParams,
			ResourceTable theEntity,
			ResourceIndexedSearchParams existingParams,
			@Nullable ca.uhn.fhir.rest.api.server.storage.TransactionDetails theTransactionDetails) {
		AddRemoveCount retVal = new AddRemoveCount();

		synchronize(
				theEntity,
				retVal,
				theParams.myStringParams,
				existingParams.myStringParams,
				null,
				theTransactionDetails);
		synchronize(
				theEntity, retVal, theParams.myTokenParams, existingParams.myTokenParams, null, theTransactionDetails);
		synchronize(
				theEntity,
				retVal,
				theParams.myNumberParams,
				existingParams.myNumberParams,
				null,
				theTransactionDetails);
		synchronize(
				theEntity,
				retVal,
				theParams.myQuantityParams,
				existingParams.myQuantityParams,
				null,
				theTransactionDetails);
		synchronize(
				theEntity,
				retVal,
				theParams.myQuantityNormalizedParams,
				existingParams.myQuantityNormalizedParams,
				null,
				theTransactionDetails);
		synchronize(
				theEntity, retVal, theParams.myDateParams, existingParams.myDateParams, null, theTransactionDetails);
		synchronize(theEntity, retVal, theParams.myUriParams, existingParams.myUriParams, null, theTransactionDetails);
		synchronize(
				theEntity,
				retVal,
				theParams.myCoordsParams,
				existingParams.myCoordsParams,
				null,
				theTransactionDetails);
		synchronize(theEntity, retVal, theParams.myLinks, existingParams.myLinks, null, theTransactionDetails);
		synchronize(
				theEntity,
				retVal,
				theParams.myComboTokenNonUnique,
				existingParams.myComboTokenNonUnique,
				null,
				theTransactionDetails);
		synchronize(
				theEntity,
				retVal,
				theParams.myComboStringUniques,
				existingParams.myComboStringUniques,
				new UniqueIndexPreExistenceChecker(),
				theTransactionDetails);

		// make sure links are indexed
		theEntity.setResourceLinks(theParams.myLinks);

		return retVal;
	}

	/**
	 * Enable batch processing mode.
	 * In batch mode, index data is collected and deferred until flushBatchMode() is called for unified processing.
	 * Uses TransactionDetails to store state, not dependent on ThreadLocal.
	 */
	public void enableBatchMode(ca.uhn.fhir.rest.api.server.storage.TransactionDetails theTransactionDetails) {
		theTransactionDetails.putUserData(XACT_BATCH_MODE, Boolean.TRUE);
		theTransactionDetails.putUserData(XACT_PENDING_BATCHES, new ArrayList<PendingIndexBatch>());
		ourLog.debug("Batch indexing mode enabled (Transaction scoped)");
	}

	/**
	 * Disable batch processing mode and execute all pending batch operations.
	 * 1. Flush once to get all RES_IDs
	 * 2. Group by index type
	 * 3. Execute one COPY per type for all data
	 * Uses TransactionDetails to store state, not dependent on ThreadLocal.
	 */
	public void flushBatchMode(ca.uhn.fhir.rest.api.server.storage.TransactionDetails theTransactionDetails) {
		Boolean enabled = (Boolean) theTransactionDetails.getUserData(XACT_BATCH_MODE);
		if (Boolean.TRUE != enabled) {
			return;
		}

		@SuppressWarnings("unchecked")
		List<PendingIndexBatch> batches =
				(List<PendingIndexBatch>) theTransactionDetails.getUserData(XACT_PENDING_BATCHES);
		if (batches == null || batches.isEmpty()) {
			theTransactionDetails.putUserData(XACT_BATCH_MODE, Boolean.FALSE);
			theTransactionDetails.clearUserData(XACT_PENDING_BATCHES);
			ourLog.debug("Batch mode: No pending data to process");
			return;
		}

		try {
			// 1. Flush once to get all RES_IDs
			myEntityManager.flush();

			// 2. Update RES_ID for all pending indexes
			for (PendingIndexBatch batch : batches) {
				Long resourceId = batch.getResourceEntity().getId().getId();
				if (resourceId != null) {
					for (BaseResourceIndex index : batch.getIndexesToAdd()) {
						index.setResourceId(resourceId);
					}
				} else {
					ourLog.warn("ResourceTable RES_ID is still null after flush: {}", batch.getResourceEntity());
				}
			}

			// 3. Group by index type, one COPY per type
			Map<Class<?>, List<BaseResourceIndex>> allIndexesByType = new HashMap<>();
			for (PendingIndexBatch batch : batches) {
				for (BaseResourceIndex index : batch.getIndexesToAdd()) {
					allIndexesByType
							.computeIfAbsent(index.getClass(), k -> new ArrayList<>())
							.add(index);
				}
			}

			// 4. Process search param identity
			for (PendingIndexBatch batch : batches) {
				for (BaseResourceIndex index : batch.getIndexesToAdd()) {
					findOrCreateSearchParamIdentity(index);
				}
			}

			// 5. Execute batch COPY by type
			if (isPostgresCopyAvailable()) {
				batchInsertAllTypesUsingCopy(allIndexesByType);
			} else {
				// Fallback to standard method
				ourLog.info("Batch mode: PostgreSQL COPY not available, using standard method");
				for (List<BaseResourceIndex> indexes : allIndexesByType.values()) {
					insertUsingStandardMethod(indexes);
				}
			}
			// 6. Flush once more to ensure consistency
			myEntityManager.flush();
		} catch (Exception e) {
			ourLog.error("Batch mode failed", e);
			throw e;
		} finally {
			theTransactionDetails.putUserData(XACT_BATCH_MODE, Boolean.FALSE);
			theTransactionDetails.clearUserData(XACT_PENDING_BATCHES);
		}
	}

	@VisibleForTesting
	public void setEntityManager(EntityManager theEntityManager) {
		myEntityManager = theEntityManager;
	}

	@VisibleForTesting
	public void setSearchParamIdentityCacheSvc(ISearchParamIdentityCacheSvc theSearchParamIdentityCacheSvc) {
		mySearchParamIdentityCacheSvc = theSearchParamIdentityCacheSvc;
	}

	@VisibleForTesting
	public void setStorageSettings(JpaStorageSettings theStorageSettings) {
		myStorageSettings = theStorageSettings;
	}

	private <T extends BaseResourceIndex> void synchronize(
			ResourceTable theEntity,
			AddRemoveCount theAddRemoveCount,
			Collection<T> theNewParams,
			Collection<T> theExistingParams,
			@Nullable IPreSaveHook<T> theAddParamPreSaveHook,
			@Nullable ca.uhn.fhir.rest.api.server.storage.TransactionDetails theTransactionDetails) {

		Collection<T> newParams = theNewParams;
		for (T next : newParams) {
			next.setResourceId(theEntity.getId().getId());
			next.setPartitionId(theEntity.getPartitionId());
			next.calculateHashes();
		}

		/*
		 * It's technically possible that the existing index collection
		 * contains duplicates. Duplicates don't actually cause any
		 * issues for searching since we always deduplicate the PIDs we
		 * get back from the search, but they are wasteful. We don't
		 * enforce uniqueness in the DB for the index tables for
		 * performance reasons (no sense adding a constraint that slows
		 * down writes when dupes don't actually hurt anything other than
		 * a bit of wasted space).
		 *
		 * So we check if there are any dupes, and if we find any we
		 * remove them.
		 */
		Set<T> existingParamsAsSet = new HashSet<>(theExistingParams.size());
		for (Iterator<T> iterator = theExistingParams.iterator(); iterator.hasNext(); ) {
			T next = iterator.next();
			next.setPlaceholderHashesIfMissing();
			if (!existingParamsAsSet.add(next)) {
				iterator.remove();
				myEntityManager.remove(next);
			}
		}

		/*
		 * HashCodes may have changed as a result of setting the partition ID, so
		 * create a new set that will reflect the new hashcodes
		 */
		newParams = new HashSet<>(newParams);

		List<T> paramsToRemove = subtract(theExistingParams, newParams);
		List<T> paramsToAdd = subtract(newParams, theExistingParams);

		if (theAddParamPreSaveHook != null) {
			theAddParamPreSaveHook.preSave(paramsToRemove, paramsToAdd);
		}

		tryToReuseIndexEntities(paramsToRemove, paramsToAdd);

		updateExistingParamsIfRequired(theExistingParams, paramsToAdd, newParams, paramsToRemove);

		for (T next : paramsToRemove) {
			if (!myEntityManager.contains(next)) {
				// If a resource is created and deleted in the same transaction, we can end up
				// in a state where we're deleting entities that don't actually exist. Hibernate
				// 6 is stricter about this, so we skip here.
				continue;
			}
			myEntityManager.remove(next);
		}

		// Check if batch mode is enabled (using TransactionDetails)
		Boolean batchModeEnabled = null;
		if (theTransactionDetails != null) {
			batchModeEnabled = (Boolean) theTransactionDetails.getUserData(XACT_BATCH_MODE);
		}

		if (Boolean.TRUE.equals(batchModeEnabled) && !paramsToAdd.isEmpty()) {
			// Batch mode: collect index data, defer flush and copy
			List<PendingIndexBatch> batches = theTransactionDetails.getOrCreateUserData(
					XACT_PENDING_BATCHES, () -> new ArrayList<PendingIndexBatch>());
			PendingIndexBatch batch = new PendingIndexBatch(theEntity, new ArrayList<>(paramsToAdd));
			batches.add(batch);

			theAddRemoveCount.addToAddCount(paramsToAdd.size());
			theAddRemoveCount.addToRemoveCount(paramsToRemove.size());

			// Replace the existing "new set" with the set of params we should be adding.
			// We're going to add them back into the entity just in case it gets updated
			// a second time within the same transaction
			theNewParams.clear();
			theNewParams.addAll(theExistingParams);
			theNewParams.addAll(paramsToAdd);
			theNewParams.removeAll(paramsToRemove);
			return;
		}

		// Non-batch mode: process immediately (original logic)
		// If paramsToAdd is empty, all indexes already exist, no insertion needed
		if (paramsToAdd.isEmpty()) {
			ourLog.debug("All indexes already exist, no new indexes to insert");
			theAddRemoveCount.addToAddCount(0);
			theAddRemoveCount.addToRemoveCount(paramsToRemove.size());
			// Replace the existing "new set" with the set of params we should be adding.
			theNewParams.clear();
			theNewParams.addAll(theExistingParams);
			theNewParams.removeAll(paramsToRemove);
			return;
		}

		insertUsingStandardMethod(paramsToAdd);

		theAddRemoveCount.addToAddCount(paramsToAdd.size());
		theAddRemoveCount.addToRemoveCount(paramsToRemove.size());

		// Replace the existing "new set" with the set of params we should be adding.
		// We're going to add them back into the entity just in case it gets updated
		// a second time within the same transaction
		theNewParams.clear();
		theNewParams.addAll(theExistingParams);
		theNewParams.addAll(paramsToAdd);
		theNewParams.removeAll(paramsToRemove);
	}

	/**
	 * Checks whether PostgreSQL COPY FROM is available and the database is PostgreSQL.
	 * This method returns the cached value initialized at system startup via afterPropertiesSet().
	 * If initialization didn't occur (e.g., in test environments), it performs a lazy initialization.
	 * Uses EntityManagerFactory to avoid transaction requirement.
	 */
	private boolean isPostgresCopyAvailable() {
		// Return cached value if already initialized
		if (myPostgresCopyAvailable != null) {
			return myPostgresCopyAvailable;
		}

		// Perform initialization check with thread safety
		synchronized (this) {
			// Double-check after acquiring lock
			if (myPostgresCopyAvailable != null) {
				return myPostgresCopyAvailable;
			}

			try {
				// Use EntityManagerFactory to get SessionFactory (no transaction needed)
				SessionFactoryImplementor sessionFactory =
						myEntityManagerFactory.unwrap(SessionFactoryImplementor.class);
				Dialect dialect = sessionFactory.getJdbcServices().getDialect();

				// Check if it's a PostgreSQL dialect
				// Supports standard PostgreSQLDialect and HAPI FHIR's custom dialect HapiFhirPostgresDialect
				String dialectClassName = dialect.getClass().getName().toLowerCase();
				boolean isPostgres = dialectClassName.contains("postgres");

				if (isPostgres) {
					// Check if PostgreSQL JDBC driver is available
					try {
						Class.forName("org.postgresql.copy.CopyManager");
						Class.forName("org.postgresql.core.BaseConnection");
						myPostgresCopyAvailable = true;
						ourLog.info("PostgreSQL COPY FROM support is available for batch index insertion");
					} catch (ClassNotFoundException e) {
						myPostgresCopyAvailable = false;
						ourLog.debug("PostgreSQL COPY FROM not available: PostgreSQL JDBC driver classes not found");
					}
				} else {
					myPostgresCopyAvailable = false;
					ourLog.debug(
							"PostgreSQL COPY FROM not available: not using PostgreSQL database. Dialect: {}",
							dialect.getClass().getName());
				}
			} catch (Exception e) {
				ourLog.warn("Error checking PostgreSQL COPY availability: {}", e.getMessage(), e);
				myPostgresCopyAvailable = false;
			}
		}

		return Boolean.TRUE.equals(myPostgresCopyAvailable);
	}

	/**
	 * Standard insert method using EntityManager.persist().
	 */
	private <T extends BaseResourceIndex> void insertUsingStandardMethod(List<T> paramsToAdd) {
		ourLog.debug("Standard insert method using EntityManager.persist()");
		for (T next : paramsToAdd) {
			findOrCreateSearchParamIdentity(next);
			if (next.getId() == null) {
				myEntityManager.persist(next);
			} else {
				myEntityManager.merge(next);
			}
		}
	}

	/**
	 * Batch insert using PostgreSQL COPY FROM for better performance.
	 * This method groups indexes by type and uses COPY FROM for each type.
	 */
	@SuppressWarnings("unchecked")
	private <T extends BaseResourceIndex> void batchInsertUsingCopy(List<T> paramsToAdd) {
		// Process search param identity first
		for (T param : paramsToAdd) {
			findOrCreateSearchParamIdentity(param);
		}

		// Group by type
		Map<Class<?>, List<T>> groupedByType = paramsToAdd.stream().collect(Collectors.groupingBy(Object::getClass));

		// Get database connection
		Session session = myEntityManager.unwrap(Session.class);
		Connection connection = session.doReturningWork(conn -> conn);

		try {
			// Use reflection to call PostgreSQL COPY
			Class<?> copyManagerClass = Class.forName("org.postgresql.copy.CopyManager");
			Class<?> baseConnectionClass = Class.forName("org.postgresql.core.BaseConnection");

			Object copyManager = copyManagerClass
					.getConstructor(baseConnectionClass)
					.newInstance(connection.unwrap(baseConnectionClass));

			// Process each type of index
			for (Map.Entry<Class<?>, List<T>> entry : groupedByType.entrySet()) {
				Class<?> indexType = entry.getKey();
				List<T> indexes = entry.getValue();

				if (indexes.isEmpty()) {
					continue;
				}

				// Pre-generate SP_ID/PID and set to entities
				String sequenceName = getSequenceNameForIndexType(indexType);
				if (sequenceName != null) {
					List<Long> spIds = preGenerateSpIds(connection, sequenceName, indexes.size());
					// Force write SP_ID/PID
					for (int i = 0; i < indexes.size(); i++) {
						indexes.get(i).setId(spIds.get(i));
					}
				}

				// Select different COPY implementation based on type (supports all index types)
				if (indexType == ResourceIndexedSearchParamToken.class) {
					copyTokenIndexes(copyManager, (List<ResourceIndexedSearchParamToken>) (List<?>) indexes);
				} else if (indexType == ResourceIndexedSearchParamString.class) {
					copyStringIndexes(copyManager, (List<ResourceIndexedSearchParamString>) (List<?>) indexes);
				} else if (indexType == ResourceIndexedSearchParamDate.class) {
					copyDateIndexes(copyManager, (List<ResourceIndexedSearchParamDate>) (List<?>) indexes);
				} else if (indexType == ResourceIndexedSearchParamNumber.class) {
					copyNumberIndexes(copyManager, (List<ResourceIndexedSearchParamNumber>) (List<?>) indexes);
				} else if (indexType == ResourceIndexedSearchParamQuantity.class) {
					copyQuantityIndexes(copyManager, (List<ResourceIndexedSearchParamQuantity>) (List<?>) indexes);
				} else if (indexType == ResourceIndexedSearchParamQuantityNormalized.class) {
					copyQuantityNormalizedIndexes(
							copyManager, (List<ResourceIndexedSearchParamQuantityNormalized>) (List<?>) indexes);
				} else if (indexType == ResourceIndexedSearchParamUri.class) {
					copyUriIndexes(copyManager, (List<ResourceIndexedSearchParamUri>) (List<?>) indexes);
				} else if (indexType == ResourceIndexedSearchParamCoords.class) {
					copyCoordsIndexes(copyManager, (List<ResourceIndexedSearchParamCoords>) (List<?>) indexes);
				} else if (indexType == ResourceLink.class) {
					copyLinkIndexes(copyManager, (List<ResourceLink>) (List<?>) indexes);
				} else if (indexType == ResourceIndexedComboTokenNonUnique.class) {
					copyComboTokenNonUniqueIndexes(
							copyManager, (List<ResourceIndexedComboTokenNonUnique>) (List<?>) indexes);
				} else if (indexType == ResourceIndexedComboStringUnique.class) {
					copyComboStringUniqueIndexes(
							copyManager, (List<ResourceIndexedComboStringUnique>) (List<?>) indexes);
				} else {
					// For unknown types, fallback to standard method
					ourLog.debug("Using standard insert for index type: {}", indexType.getSimpleName());
					insertUsingStandardMethod(indexes);
				}
			}

			// After COPY FROM completes, flush EntityManager to ensure consistency
			// Note: COPY FROM bypasses Hibernate, so entities won't automatically get generated IDs
			// But index entities usually don't need immediate ID access, so this just ensures data is committed
			myEntityManager.flush();

		} catch (Exception e) {
			throw new RuntimeException("Failed to execute PostgreSQL COPY FROM", e);
		}
	}

	/**
	 * Copy Token indexes using PostgreSQL COPY FROM.
	 */
	private void copyTokenIndexes(Object copyManager, List<ResourceIndexedSearchParamToken> indexes) {
		try {
			// Build CSV data
			StringBuilder csvData = new StringBuilder();
			for (ResourceIndexedSearchParamToken index : indexes) {
				csvData.append(formatTokenIndexAsCsv(index)).append("\n");
			}

			// COPY FROM command - uses TEXT format, tab delimiter
			// COPY FROM command now includes SP_ID
			String copySql = "COPY HFJ_SPIDX_TOKEN (SP_ID, RES_ID, PARTITION_ID, SP_NAME, RES_TYPE, "
					+ "HASH_IDENTITY, SP_MISSING, HASH_SYS, HASH_SYS_AND_VALUE, HASH_VALUE, "
					+ "SP_SYSTEM, SP_VALUE, SP_UPDATED) FROM STDIN WITH (FORMAT TEXT, DELIMITER E'\\t')";

			// Execute COPY
			Reader reader = new StringReader(csvData.toString());
			Long rowsCopied = (Long) copyManager
					.getClass()
					.getMethod("copyIn", String.class, Reader.class)
					.invoke(copyManager, copySql, reader);

			ourLog.debug("Copied {} token indexes using PostgreSQL COPY FROM", rowsCopied);
		} catch (Exception e) {
			throw new RuntimeException("Failed to copy token indexes", e);
		}
	}

	/**
	 * Copy String indexes using PostgreSQL COPY FROM.
	 */
	private void copyStringIndexes(Object copyManager, List<ResourceIndexedSearchParamString> indexes) {
		try {
			// Build CSV data
			StringBuilder csvData = new StringBuilder();
			for (ResourceIndexedSearchParamString index : indexes) {
				csvData.append(formatStringIndexAsCsv(index)).append("\n");
			}

			// COPY FROM command - uses TEXT format, tab delimiter
			// COPY FROM command now includes SP_ID
			String copySql = "COPY HFJ_SPIDX_STRING (SP_ID, RES_ID, PARTITION_ID, SP_NAME, RES_TYPE, "
					+ "HASH_IDENTITY, SP_MISSING, HASH_EXACT, HASH_NORM_PREFIX, "
					+ "SP_VALUE_NORMALIZED, SP_VALUE_EXACT, SP_UPDATED) FROM STDIN WITH (FORMAT TEXT, DELIMITER E'\\t')";

			// Execute COPY
			Reader reader = new StringReader(csvData.toString());
			Long rowsCopied = (Long) copyManager
					.getClass()
					.getMethod("copyIn", String.class, Reader.class)
					.invoke(copyManager, copySql, reader);

			ourLog.debug("Copied {} string indexes using PostgreSQL COPY FROM", rowsCopied);
		} catch (Exception e) {
			throw new RuntimeException("Failed to copy string indexes", e);
		}
	}

	/**
	 * Format Token index as CSV row for COPY FROM.
	 */
	private String formatTokenIndexAsCsv(ResourceIndexedSearchParamToken index) {
		// PostgreSQL COPY TEXT format: uses tab delimiter, NULL values represented as \N
		// Date format: uses PostgreSQL timestamp format
		String updatedValue = "\\N";
		if (index.getUpdated() != null) {
			// PostgreSQL timestamp format: YYYY-MM-DD HH:MM:SS.ffffff
			java.sql.Timestamp ts = new java.sql.Timestamp(index.getUpdated().getTime());
			updatedValue = ts.toString();
		}

		return String.join(
				"\t",
				formatResourceId(index.getId()), // First column outputs SP_ID
				formatResourceId(getResourceIdFromIndex(index)),
				formatPartitionId(index.getPartitionId()),
				escapeCsvValue(index.getParamName()),
				escapeCsvValue(index.getResourceType()),
				index.getHashIdentity() != null ? String.valueOf(index.getHashIdentity()) : "\\N",
				String.valueOf(index.isMissing()),
				index.getHashSystem() != null ? String.valueOf(index.getHashSystem()) : "\\N",
				index.getHashSystemAndValue() != null ? String.valueOf(index.getHashSystemAndValue()) : "\\N",
				index.getHashValue() != null ? String.valueOf(index.getHashValue()) : "\\N",
				escapeCsvValue(index.getSystem()),
				escapeCsvValue(index.getValue()),
				updatedValue);
	}

	/**
	 * Format String index as CSV row for COPY FROM.
	 */
	private String formatStringIndexAsCsv(ResourceIndexedSearchParamString index) {
		// PostgreSQL COPY TEXT format: uses tab delimiter, NULL values represented as \N
		// Date format: uses PostgreSQL timestamp format
		String updatedValue = "\\N";
		if (index.getUpdated() != null) {
			// PostgreSQL timestamp format: YYYY-MM-DD HH:MM:SS.ffffff
			java.sql.Timestamp ts = new java.sql.Timestamp(index.getUpdated().getTime());
			updatedValue = ts.toString();
		}

		return String.join(
				"\t",
				formatResourceId(index.getId()), // First column outputs SP_ID
				formatResourceId(getResourceIdFromIndex(index)),
				formatPartitionId(index.getPartitionId()),
				escapeCsvValue(index.getParamName()),
				escapeCsvValue(index.getResourceType()),
				index.getHashIdentity() != null ? String.valueOf(index.getHashIdentity()) : "\\N",
				String.valueOf(index.isMissing()),
				index.getHashExact() != null ? String.valueOf(index.getHashExact()) : "\\N",
				index.getHashNormalizedPrefix() != null ? String.valueOf(index.getHashNormalizedPrefix()) : "\\N",
				escapeCsvValue(index.getValueNormalized()),
				escapeCsvValue(index.getValueExact()),
				updatedValue);
	}

	/**
	 * Escape TEXT value for PostgreSQL COPY FROM (TEXT format).
	 * PostgreSQL TEXT format uses backslash escaping.
	 */
	private String escapeCsvValue(String value) {
		if (value == null) {
			return "\\N";
		}
		// PostgreSQL TEXT format escaping rules
		return value.replace("\\", "\\\\")
				.replace("\t", "\\t")
				.replace("\n", "\\n")
				.replace("\r", "\\r")
				.replace("\b", "\\b")
				.replace("\f", "\\f")
				.replace("\u0000", "\\0"); // NULL character
	}

	/**
	 * Format a timestamp for PostgreSQL COPY FROM.
	 */
	private String formatTimestamp(Date date) {
		if (date == null) {
			return "\\N";
		}
		java.sql.Timestamp ts = new java.sql.Timestamp(date.getTime());
		return ts.toString();
	}

	/**
	 * Format resource ID for PostgreSQL COPY FROM.
	 * Returns "\\N" if the ID is null, otherwise returns the string representation.
	 * This is a defensive check - RES_ID should never be null in normal operation,
	 * but we handle it gracefully to avoid runtime errors.
	 */
	private String formatResourceId(Long resourceId) {
		return resourceId != null ? String.valueOf(resourceId) : "\\N";
	}

	/**
	 * Get RES_ID from index, prefer getResourcePid() if available, otherwise use reflection to get myResourceId.
	 * This is to solve the issue where in COPY FROM case, JPA is bypassed and myResourcePid won't be automatically populated.
	 */
	private Long getResourceIdFromIndex(BaseResourceIndex index) {
		// First try to use getResourcePid() (only valid for BaseResourceIndexedSearchParam and its subclasses)
		if (index instanceof BaseResourceIndexedSearchParam) {
			Long resourcePid = ((BaseResourceIndexedSearchParam) index).getResourcePid();
			if (resourcePid != null) {
				return resourcePid;
			}
		}

		// If getResourcePid() returns null or is unavailable, try to use reflection to get myResourceId
		// This is because in COPY FROM case, JPA is bypassed and myResourcePid won't be automatically populated
		// But setResourceId() has already set myResourceId, so we can get it via reflection
		try {
			java.lang.reflect.Field resourceIdField = index.getClass().getDeclaredField("myResourceId");
			resourceIdField.setAccessible(true);
			return (Long) resourceIdField.get(index);
		} catch (NoSuchFieldException e) {
			// Some index types may not have myResourceId field (e.g., ResourceLink), this is normal
			ourLog.debug(
					"Index type {} does not have myResourceId field",
					index.getClass().getSimpleName());
			return null;
		} catch (Exception e) {
			ourLog.debug(
					"Could not get myResourceId via reflection for {}: {}",
					index.getClass().getSimpleName(),
					e.getMessage());
			return null;
		}
	}

	/**
	 * Format partition ID for PostgreSQL COPY FROM.
	 * Correctly extracts the actual integer ID from PartitionablePartitionId.
	 * Returns "\\N" if the partition ID is null, otherwise returns the string representation of the integer ID.
	 */
	private String formatPartitionId(PartitionablePartitionId partitionId) {
		if (partitionId != null && partitionId.getPartitionId() != null) {
			return String.valueOf(partitionId.getPartitionId());
		}
		return "\\N";
	}

	/**
	 * Format a number for PostgreSQL COPY FROM.
	 */
	private String formatNumber(Number number) {
		if (number == null) {
			return "\\N";
		}
		return number.toString();
	}

	/**
	 * Copy Date indexes using PostgreSQL COPY FROM.
	 */
	private void copyDateIndexes(Object copyManager, List<ResourceIndexedSearchParamDate> indexes) {
		try {
			StringBuilder csvData = new StringBuilder();
			for (ResourceIndexedSearchParamDate index : indexes) {
				csvData.append(formatDateIndexAsCsv(index)).append("\n");
			}

			// COPY FROM command now includes SP_ID
			String copySql = "COPY HFJ_SPIDX_DATE (SP_ID, RES_ID, PARTITION_ID, SP_NAME, RES_TYPE, "
					+ "HASH_IDENTITY, SP_MISSING, SP_VALUE_LOW, SP_VALUE_HIGH, "
					+ "SP_VALUE_LOW_DATE_ORDINAL, SP_VALUE_HIGH_DATE_ORDINAL, SP_UPDATED) "
					+ "FROM STDIN WITH (FORMAT TEXT, DELIMITER E'\\t')";

			Reader reader = new StringReader(csvData.toString());
			Long rowsCopied = (Long) copyManager
					.getClass()
					.getMethod("copyIn", String.class, Reader.class)
					.invoke(copyManager, copySql, reader);

			ourLog.debug("Copied {} date indexes using PostgreSQL COPY FROM", rowsCopied);
		} catch (Exception e) {
			throw new RuntimeException("Failed to copy date indexes", e);
		}
	}

	/**
	 * Format Date index as CSV row for COPY FROM.
	 */
	private String formatDateIndexAsCsv(ResourceIndexedSearchParamDate index) {
		return String.join(
				"\t",
				formatResourceId(index.getId()), // First column outputs SP_ID
				formatResourceId(getResourceIdFromIndex(index)),
				formatPartitionId(index.getPartitionId()),
				escapeCsvValue(index.getParamName()),
				escapeCsvValue(index.getResourceType()),
				index.getHashIdentity() != null ? String.valueOf(index.getHashIdentity()) : "\\N",
				String.valueOf(index.isMissing()),
				formatTimestamp(index.getValueLow()),
				formatTimestamp(index.getValueHigh()),
				formatNumber(index.getValueLowDateOrdinal()),
				formatNumber(index.getValueHighDateOrdinal()),
				formatTimestamp(index.getUpdated()));
	}

	/**
	 * Copy Number indexes using PostgreSQL COPY FROM.
	 */
	private void copyNumberIndexes(Object copyManager, List<ResourceIndexedSearchParamNumber> indexes) {
		try {
			StringBuilder csvData = new StringBuilder();
			for (ResourceIndexedSearchParamNumber index : indexes) {
				csvData.append(formatNumberIndexAsCsv(index)).append("\n");
			}

			// COPY FROM command now includes SP_ID
			String copySql = "COPY HFJ_SPIDX_NUMBER (SP_ID, RES_ID, PARTITION_ID, SP_NAME, RES_TYPE, "
					+ "HASH_IDENTITY, SP_MISSING, SP_VALUE, SP_UPDATED) "
					+ "FROM STDIN WITH (FORMAT TEXT, DELIMITER E'\\t')";

			Reader reader = new StringReader(csvData.toString());
			Long rowsCopied = (Long) copyManager
					.getClass()
					.getMethod("copyIn", String.class, Reader.class)
					.invoke(copyManager, copySql, reader);

			ourLog.debug("Copied {} number indexes using PostgreSQL COPY FROM", rowsCopied);
		} catch (Exception e) {
			throw new RuntimeException("Failed to copy number indexes", e);
		}
	}

	/**
	 * Format Number index as CSV row for COPY FROM.
	 */
	private String formatNumberIndexAsCsv(ResourceIndexedSearchParamNumber index) {
		String valueStr = "\\N";
		if (index.getValue() != null) {
			valueStr = index.getValue().toString();
		}
		return String.join(
				"\t",
				formatResourceId(index.getId()), // First column outputs SP_ID
				formatResourceId(getResourceIdFromIndex(index)),
				formatPartitionId(index.getPartitionId()),
				escapeCsvValue(index.getParamName()),
				escapeCsvValue(index.getResourceType()),
				index.getHashIdentity() != null ? String.valueOf(index.getHashIdentity()) : "\\N",
				String.valueOf(index.isMissing()),
				valueStr,
				formatTimestamp(index.getUpdated()));
	}

	/**
	 * Copy Quantity indexes using PostgreSQL COPY FROM.
	 */
	private void copyQuantityIndexes(Object copyManager, List<ResourceIndexedSearchParamQuantity> indexes) {
		try {
			StringBuilder csvData = new StringBuilder();
			for (ResourceIndexedSearchParamQuantity index : indexes) {
				csvData.append(formatQuantityIndexAsCsv(index)).append("\n");
			}

			// COPY FROM command now includes SP_ID
			String copySql = "COPY HFJ_SPIDX_QUANTITY (SP_ID, RES_ID, PARTITION_ID, SP_NAME, RES_TYPE, "
					+ "HASH_IDENTITY, SP_MISSING, HASH_IDENTITY_AND_UNITS, HASH_IDENTITY_SYS_UNITS, "
					+ "SP_SYSTEM, SP_UNITS, SP_VALUE, SP_UPDATED) "
					+ "FROM STDIN WITH (FORMAT TEXT, DELIMITER E'\\t')";

			Reader reader = new StringReader(csvData.toString());
			Long rowsCopied = (Long) copyManager
					.getClass()
					.getMethod("copyIn", String.class, Reader.class)
					.invoke(copyManager, copySql, reader);

			ourLog.debug("Copied {} quantity indexes using PostgreSQL COPY FROM", rowsCopied);
		} catch (Exception e) {
			throw new RuntimeException("Failed to copy quantity indexes", e);
		}
	}

	/**
	 * Format Quantity index as CSV row for COPY FROM.
	 */
	private String formatQuantityIndexAsCsv(ResourceIndexedSearchParamQuantity index) {
		return String.join(
				"\t",
				formatResourceId(index.getId()), // First column outputs SP_ID
				formatResourceId(getResourceIdFromIndex(index)),
				formatPartitionId(index.getPartitionId()),
				escapeCsvValue(index.getParamName()),
				escapeCsvValue(index.getResourceType()),
				index.getHashIdentity() != null ? String.valueOf(index.getHashIdentity()) : "\\N",
				String.valueOf(index.isMissing()),
				formatNumber(index.getHashIdentityAndUnits()),
				formatNumber(index.getHashIdentitySystemAndUnits()),
				escapeCsvValue(index.getSystem()),
				escapeCsvValue(index.getUnits()),
				formatNumber(index.getValue()),
				formatTimestamp(index.getUpdated()));
	}

	/**
	 * Copy QuantityNormalized indexes using PostgreSQL COPY FROM.
	 */
	private void copyQuantityNormalizedIndexes(
			Object copyManager, List<ResourceIndexedSearchParamQuantityNormalized> indexes) {
		try {
			StringBuilder csvData = new StringBuilder();
			for (ResourceIndexedSearchParamQuantityNormalized index : indexes) {
				csvData.append(formatQuantityNormalizedIndexAsCsv(index)).append("\n");
			}

			// COPY FROM command now includes SP_ID
			String copySql = "COPY HFJ_SPIDX_QUANTITY_NRML (SP_ID, RES_ID, PARTITION_ID, SP_NAME, RES_TYPE, "
					+ "HASH_IDENTITY, SP_MISSING, HASH_IDENTITY_AND_UNITS, HASH_IDENTITY_SYS_UNITS, "
					+ "SP_SYSTEM, SP_UNITS, SP_VALUE, SP_UPDATED) "
					+ "FROM STDIN WITH (FORMAT TEXT, DELIMITER E'\\t')";

			Reader reader = new StringReader(csvData.toString());
			Long rowsCopied = (Long) copyManager
					.getClass()
					.getMethod("copyIn", String.class, Reader.class)
					.invoke(copyManager, copySql, reader);

			ourLog.debug("Copied {} quantity normalized indexes using PostgreSQL COPY FROM", rowsCopied);
		} catch (Exception e) {
			throw new RuntimeException("Failed to copy quantity normalized indexes", e);
		}
	}

	/**
	 * Format QuantityNormalized index as CSV row for COPY FROM.
	 */
	private String formatQuantityNormalizedIndexAsCsv(ResourceIndexedSearchParamQuantityNormalized index) {
		return String.join(
				"\t",
				formatResourceId(index.getId()), // First column outputs SP_ID
				formatResourceId(getResourceIdFromIndex(index)),
				formatPartitionId(index.getPartitionId()),
				escapeCsvValue(index.getParamName()),
				escapeCsvValue(index.getResourceType()),
				index.getHashIdentity() != null ? String.valueOf(index.getHashIdentity()) : "\\N",
				String.valueOf(index.isMissing()),
				formatNumber(index.getHashIdentityAndUnits()),
				formatNumber(index.getHashIdentitySystemAndUnits()),
				escapeCsvValue(index.getSystem()),
				escapeCsvValue(index.getUnits()),
				formatNumber(index.getValue()),
				formatTimestamp(index.getUpdated()));
	}

	/**
	 * Copy URI indexes using PostgreSQL COPY FROM.
	 */
	private void copyUriIndexes(Object copyManager, List<ResourceIndexedSearchParamUri> indexes) {
		try {
			StringBuilder csvData = new StringBuilder();
			for (ResourceIndexedSearchParamUri index : indexes) {
				csvData.append(formatUriIndexAsCsv(index)).append("\n");
			}

			// COPY FROM command now includes SP_ID
			String copySql = "COPY HFJ_SPIDX_URI (SP_ID, RES_ID, PARTITION_ID, SP_NAME, RES_TYPE, "
					+ "HASH_IDENTITY, SP_MISSING, HASH_URI, SP_URI, SP_UPDATED) "
					+ "FROM STDIN WITH (FORMAT TEXT, DELIMITER E'\\t')";

			Reader reader = new StringReader(csvData.toString());
			Long rowsCopied = (Long) copyManager
					.getClass()
					.getMethod("copyIn", String.class, Reader.class)
					.invoke(copyManager, copySql, reader);

			ourLog.debug("Copied {} URI indexes using PostgreSQL COPY FROM", rowsCopied);
		} catch (Exception e) {
			throw new RuntimeException("Failed to copy URI indexes", e);
		}
	}

	/**
	 * Format URI index as CSV row for COPY FROM.
	 */
	private String formatUriIndexAsCsv(ResourceIndexedSearchParamUri index) {
		return String.join(
				"\t",
				formatResourceId(index.getId()), // First column outputs SP_ID
				formatResourceId(getResourceIdFromIndex(index)),
				formatPartitionId(index.getPartitionId()),
				escapeCsvValue(index.getParamName()),
				escapeCsvValue(index.getResourceType()),
				index.getHashIdentity() != null ? String.valueOf(index.getHashIdentity()) : "\\N",
				String.valueOf(index.isMissing()),
				formatNumber(index.getHashUri()),
				escapeCsvValue(index.getUri()),
				formatTimestamp(index.getUpdated()));
	}

	/**
	 * Copy Coords indexes using PostgreSQL COPY FROM.
	 */
	private void copyCoordsIndexes(Object copyManager, List<ResourceIndexedSearchParamCoords> indexes) {
		try {
			StringBuilder csvData = new StringBuilder();
			for (ResourceIndexedSearchParamCoords index : indexes) {
				csvData.append(formatCoordsIndexAsCsv(index)).append("\n");
			}

			// COPY FROM command now includes SP_ID
			String copySql = "COPY HFJ_SPIDX_COORDS (SP_ID, RES_ID, PARTITION_ID, SP_NAME, RES_TYPE, "
					+ "HASH_IDENTITY, SP_MISSING, SP_LATITUDE, SP_LONGITUDE, SP_UPDATED) "
					+ "FROM STDIN WITH (FORMAT TEXT, DELIMITER E'\\t')";

			Reader reader = new StringReader(csvData.toString());
			Long rowsCopied = (Long) copyManager
					.getClass()
					.getMethod("copyIn", String.class, Reader.class)
					.invoke(copyManager, copySql, reader);

			ourLog.debug("Copied {} coords indexes using PostgreSQL COPY FROM", rowsCopied);
		} catch (Exception e) {
			throw new RuntimeException("Failed to copy coords indexes", e);
		}
	}

	/**
	 * Format Coords index as CSV row for COPY FROM.
	 */
	private String formatCoordsIndexAsCsv(ResourceIndexedSearchParamCoords index) {
		return String.join(
				"\t",
				formatResourceId(index.getId()), // First column outputs SP_ID
				formatResourceId(getResourceIdFromIndex(index)),
				formatPartitionId(index.getPartitionId()),
				escapeCsvValue(index.getParamName()),
				escapeCsvValue(index.getResourceType()),
				index.getHashIdentity() != null ? String.valueOf(index.getHashIdentity()) : "\\N",
				String.valueOf(index.isMissing()),
				formatNumber(index.getLatitude()),
				formatNumber(index.getLongitude()),
				formatTimestamp(index.getUpdated()));
	}

	/**
	 * Copy Link indexes using PostgreSQL COPY FROM.
	 */
	private void copyLinkIndexes(Object copyManager, List<ResourceLink> indexes) {
		try {
			StringBuilder csvData = new StringBuilder();
			for (ResourceLink index : indexes) {
				csvData.append(formatLinkIndexAsCsv(index)).append("\n");
			}

			// COPY FROM command now includes PID
			String copySql = "COPY HFJ_RES_LINK (PID, SRC_RESOURCE_ID, PARTITION_ID, SRC_PATH, "
					+ "SOURCE_RESOURCE_TYPE, TARGET_RESOURCE_ID, TARGET_RES_PARTITION_ID, "
					+ "TARGET_RESOURCE_TYPE, TARGET_RESOURCE_URL, TARGET_RESOURCE_VERSION, SP_UPDATED) "
					+ "FROM STDIN WITH (FORMAT TEXT, DELIMITER E'\\t')";

			Reader reader = new StringReader(csvData.toString());
			Long rowsCopied = (Long) copyManager
					.getClass()
					.getMethod("copyIn", String.class, Reader.class)
					.invoke(copyManager, copySql, reader);

			ourLog.debug("Copied {} link indexes using PostgreSQL COPY FROM", rowsCopied);
		} catch (Exception e) {
			throw new RuntimeException("Failed to copy link indexes", e);
		}
	}

	/**
	 * Format Link index as CSV row for COPY FROM.
	 */
	private String formatLinkIndexAsCsv(ResourceLink index) {
		Long sourceResourceId = null;
		if (index.getSourceResource() != null && index.getSourceResource().getId() != null) {
			sourceResourceId = index.getSourceResource().getId().getId();
		}
		return String.join(
				"\t",
				formatResourceId(index.getId()), // First column outputs PID
				sourceResourceId != null ? String.valueOf(sourceResourceId) : "\\N",
				formatPartitionId(index.getPartitionId()),
				escapeCsvValue(index.getSourcePath()),
				escapeCsvValue(index.getSourceResourceType()),
				formatNumber(index.getTargetResourcePid()),
				index.getTargetResourcePartitionId() != null
						? String.valueOf(index.getTargetResourcePartitionId())
						: "\\N",
				escapeCsvValue(index.getTargetResourceType()),
				escapeCsvValue(index.getTargetResourceUrl()),
				formatNumber(index.getTargetResourceVersion()),
				formatTimestamp(index.getUpdated()));
	}

	/**
	 * Copy ComboTokenNonUnique indexes using PostgreSQL COPY FROM.
	 */
	private void copyComboTokenNonUniqueIndexes(Object copyManager, List<ResourceIndexedComboTokenNonUnique> indexes) {
		try {
			StringBuilder csvData = new StringBuilder();
			for (ResourceIndexedComboTokenNonUnique index : indexes) {
				csvData.append(formatComboTokenNonUniqueIndexAsCsv(index)).append("\n");
			}

			// COPY FROM command now includes PID
			String copySql = "COPY HFJ_IDX_CMB_TOK_NU (PID, RES_ID, PARTITION_ID, HASH_COMPLETE, IDX_STRING) "
					+ "FROM STDIN WITH (FORMAT TEXT, DELIMITER E'\\t')";

			Reader reader = new StringReader(csvData.toString());
			Long rowsCopied = (Long) copyManager
					.getClass()
					.getMethod("copyIn", String.class, Reader.class)
					.invoke(copyManager, copySql, reader);

			ourLog.debug("Copied {} combo token non-unique indexes using PostgreSQL COPY FROM", rowsCopied);
		} catch (Exception e) {
			throw new RuntimeException("Failed to copy combo token non-unique indexes", e);
		}
	}

	/**
	 * Format ComboTokenNonUnique index as CSV row for COPY FROM.
	 */
	private String formatComboTokenNonUniqueIndexAsCsv(ResourceIndexedComboTokenNonUnique index) {
		Long resourceId = null;
		if (index.getResource() != null && index.getResource().getId() != null) {
			resourceId = index.getResource().getId().getId();
		}
		return String.join(
				"\t",
				formatResourceId(index.getId()), // First column outputs PID
				resourceId != null ? String.valueOf(resourceId) : "\\N",
				formatPartitionId(index.getPartitionId()),
				formatNumber(index.getHashComplete()),
				escapeCsvValue(index.getIndexString()));
	}

	/**
	 * Copy ComboStringUnique indexes using PostgreSQL COPY FROM.
	 */
	private void copyComboStringUniqueIndexes(Object copyManager, List<ResourceIndexedComboStringUnique> indexes) {
		try {
			StringBuilder csvData = new StringBuilder();
			for (ResourceIndexedComboStringUnique index : indexes) {
				csvData.append(formatComboStringUniqueIndexAsCsv(index)).append("\n");
			}

			// COPY FROM command now includes PID
			String copySql = "COPY HFJ_IDX_CMP_STRING_UNIQ (PID, RES_ID, PARTITION_ID, HASH_COMPLETE, "
					+ "HASH_COMPLETE_2, IDX_STRING) "
					+ "FROM STDIN WITH (FORMAT TEXT, DELIMITER E'\\t')";

			Reader reader = new StringReader(csvData.toString());
			Long rowsCopied = (Long) copyManager
					.getClass()
					.getMethod("copyIn", String.class, Reader.class)
					.invoke(copyManager, copySql, reader);

			ourLog.debug("Copied {} combo string unique indexes using PostgreSQL COPY FROM", rowsCopied);
		} catch (Exception e) {
			throw new RuntimeException("Failed to copy combo string unique indexes", e);
		}
	}

	/**
	 * Format ComboStringUnique index as CSV row for COPY FROM.
	 */
	private String formatComboStringUniqueIndexAsCsv(ResourceIndexedComboStringUnique index) {
		Long resourceId = null;
		if (index.getResource() != null && index.getResource().getId() != null) {
			resourceId = index.getResource().getId().getId();
		}
		return String.join(
				"\t",
				formatResourceId(index.getId()), // First column outputs PID
				resourceId != null ? String.valueOf(resourceId) : "\\N",
				formatPartitionId(index.getPartitionId()),
				formatNumber(index.getHashComplete()),
				formatNumber(index.getHashComplete2()),
				escapeCsvValue(index.getIndexString()));
	}

	/**
	 * Checks whether the Indexed Search Parameter hash identity exists in the cache.
	 * If the identity is missing, a new {@link IndexedSearchParamIdentity} will be
	 * created asynchronously in a separate thread.
	 *
	 * <p>For details, see:
	 * {@link SearchParamIdentityCacheSvcImpl#findOrCreateSearchParamIdentity(Long, String, String)}</p>
	 */
	private <T extends BaseResourceIndex> void findOrCreateSearchParamIdentity(T theNewParam) {
		if (theNewParam instanceof BaseResourceIndexedSearchParam) {
			BaseResourceIndexedSearchParam indexedSearchParam = ((BaseResourceIndexedSearchParam) theNewParam);
			mySearchParamIdentityCacheSvc.findOrCreateSearchParamIdentity(
					indexedSearchParam.getHashIdentity(),
					indexedSearchParam.getResourceType(),
					indexedSearchParam.getParamName());
		}
	}

	/**
	 * <p>
	 * This method performs an update of Search Parameter's fields in the case of
	 * <code>$reindex</code> or update operation by:
	 * 1. Marking existing entities for updating to apply index storage optimization,
	 * if it is enabled (disabled by default).
	 * 2. Recovering <code>SP_NAME</code>, <code>RES_TYPE</code> values of Search Parameter's fields
	 * for existing entities in case if index storage optimization is disabled (but was enabled previously).
	 * </p>
	 * For details, see: {@link StorageSettings#isIndexStorageOptimized()}
	 */
	private <T extends BaseResourceIndex> void updateExistingParamsIfRequired(
			Collection<T> theExistingParams,
			List<T> theParamsToAdd,
			Collection<T> theNewParams,
			List<T> theParamsToRemove) {

		theExistingParams.stream()
				.filter(BaseResourceIndexedSearchParam.class::isInstance)
				.map(BaseResourceIndexedSearchParam.class::cast)
				.filter(this::isSearchParameterUpdateRequired)
				.filter(sp -> !theParamsToAdd.contains(sp))
				.filter(sp -> !theParamsToRemove.contains(sp))
				.forEach(sp -> {
					// force hibernate to update Search Parameter entity by resetting SP_UPDATED value
					sp.setUpdated(new Date());
					recoverExistingSearchParameterIfRequired(sp, theNewParams);
					theParamsToAdd.add((T) sp);
				});
	}

	/**
	 * Search parameters should be updated after changing IndexStorageOptimized setting.
	 * If IndexStorageOptimized is disabled (and was enabled previously), this method copies paramName
	 * and Resource Type from extracted to existing search parameter.
	 */
	private <T extends BaseResourceIndex> void recoverExistingSearchParameterIfRequired(
			BaseResourceIndexedSearchParam theSearchParamToRecover, Collection<T> theNewParams) {
		if (!myStorageSettings.isIndexStorageOptimized()) {
			theNewParams.stream()
					.filter(BaseResourceIndexedSearchParam.class::isInstance)
					.map(BaseResourceIndexedSearchParam.class::cast)
					.filter(paramToAdd -> paramToAdd.equals(theSearchParamToRecover))
					.findFirst()
					.ifPresent(newParam -> {
						theSearchParamToRecover.restoreParamName(newParam.getParamName());
						theSearchParamToRecover.setResourceType(newParam.getResourceType());
					});
		}
	}

	private boolean isSearchParameterUpdateRequired(BaseResourceIndexedSearchParam theSearchParameter) {
		return (myStorageSettings.isIndexStorageOptimized() && !theSearchParameter.isIndexStorageOptimized())
				|| (!myStorageSettings.isIndexStorageOptimized() && theSearchParameter.isIndexStorageOptimized());
	}

	/**
	 * The logic here is that often times when we update a resource we are dropping
	 * one index row and adding another. This method tries to reuse rows that would otherwise
	 * have been deleted by updating them with the contents of rows that would have
	 * otherwise been added. In other words, we're trying to replace
	 * "one delete + one insert" with "one update"
	 *
	 * @param theIndexesToRemove The rows that would be removed
	 * @param theIndexesToAdd    The rows that would be added
	 */
	private <T extends BaseResourceIndex> void tryToReuseIndexEntities(
			List<T> theIndexesToRemove, List<T> theIndexesToAdd) {
		for (int addIndex = 0; addIndex < theIndexesToAdd.size(); addIndex++) {

			// If there are no more rows to remove, there's nothing we can reuse
			if (theIndexesToRemove.isEmpty()) {
				break;
			}

			T targetEntity = theIndexesToAdd.get(addIndex);
			if (targetEntity.getId() != null) {
				continue;
			}

			// Take a row we were going to remove, and repurpose its ID
			T entityToReuse = theIndexesToRemove.remove(theIndexesToRemove.size() - 1);
			entityToReuse.copyMutableValuesFrom(targetEntity);
			theIndexesToAdd.set(addIndex, entityToReuse);
		}
	}

	public static <T> List<T> subtract(Collection<T> theSubtractFrom, Collection<T> theToSubtract) {
		assert theSubtractFrom != theToSubtract || (theSubtractFrom.isEmpty());

		if (theSubtractFrom.isEmpty()) {
			return new ArrayList<>();
		}

		ArrayList<T> retVal = new ArrayList<>();
		for (T next : theSubtractFrom) {
			if (!theToSubtract.contains(next)) {
				retVal.add(next);
			}
		}
		return retVal;
	}

	private interface IPreSaveHook<T> {

		void preSave(Collection<T> theParamsToRemove, Collection<T> theParamsToAdd);
	}

	private class UniqueIndexPreExistenceChecker implements IPreSaveHook<ResourceIndexedComboStringUnique> {

		@Override
		public void preSave(
				Collection<ResourceIndexedComboStringUnique> theParamsToRemove,
				Collection<ResourceIndexedComboStringUnique> theParamsToAdd) {
			if (myStorageSettings.isUniqueIndexesCheckedBeforeSave()) {
				for (ResourceIndexedComboStringUnique theIndex : theParamsToAdd) {
					ResourceIndexedComboStringUnique existing =
							myResourceIndexedCompositeStringUniqueDao.findByQueryString(theIndex.getIndexString());
					if (existing != null) {

						/*
						 * If we're reindexing, and the previous index row is being updated
						 * to add previously missing hashes, we may falsely detect that the index
						 * creation is going to fail.
						 */
						boolean existingIndexIsScheduledForRemoval = false;
						for (var next : theParamsToRemove) {
							if (existing == next) {
								existingIndexIsScheduledForRemoval = true;
								break;
							}
						}
						if (existingIndexIsScheduledForRemoval) {
							continue;
						}

						String searchParameterId = "(unknown)";
						if (theIndex.getSearchParameterId() != null) {
							searchParameterId = theIndex.getSearchParameterId().getValue();
						}

						String msg = myFhirContext
								.getLocalizer()
								.getMessage(
										BaseHapiFhirDao.class,
										"uniqueIndexConflictFailure",
										existing.getResource().getResourceType(),
										theIndex.getIndexString(),
										existing.getResource()
												.getIdDt()
												.toUnqualifiedVersionless()
												.getValue(),
										searchParameterId);

						// Use ResourceVersionConflictException here because the HapiTransactionService
						// catches this and can retry it if needed
						throw new ResourceVersionConflictException(Msg.code(1093) + msg);
					}
				}
			}
		}
	}

	/**
	 * Get the corresponding sequence name for the index type.
	 */
	private String getSequenceNameForIndexType(Class<?> indexType) {
		if (indexType == ResourceIndexedSearchParamString.class) {
			return "seq_spidx_string";
		} else if (indexType == ResourceIndexedSearchParamToken.class) {
			return "seq_spidx_token";
		} else if (indexType == ResourceIndexedSearchParamDate.class) {
			return "seq_spidx_date";
		} else if (indexType == ResourceIndexedSearchParamNumber.class) {
			return "seq_spidx_number";
		} else if (indexType == ResourceIndexedSearchParamQuantity.class) {
			return "seq_spidx_quantity";
		} else if (indexType == ResourceIndexedSearchParamQuantityNormalized.class) {
			return "seq_spidx_quantity_nrml";
		} else if (indexType == ResourceIndexedSearchParamUri.class) {
			return "seq_spidx_uri";
		} else if (indexType == ResourceIndexedSearchParamCoords.class) {
			return "seq_spidx_coords";
		} else if (indexType == ResourceLink.class) {
			return "seq_reslink_id";
		} else if (indexType == ResourceIndexedComboTokenNonUnique.class) {
			return "seq_idxcmbtoknu_id";
		} else if (indexType == ResourceIndexedComboStringUnique.class) {
			return "seq_idxcmpstruniq_id";
		}
		return null;
	}

	/**
	 * Pre-generate SP_ID/PID: use jump-style batch ID retrieval (avoid currval failure).
	 *
	 * This method uses a two-step strategy:
	 * 1. Force initialize sequence (avoid currval failure)
	 * 2. Jump-style value retrieval (one SQL call to get entire ID range, very fast!)
	 */
	private List<Long> preGenerateSpIds(Connection connection, String sequenceName, int count) throws SQLException {
		if (count <= 0) {
			return new ArrayList<>();
		}

		// Step 1: Force initialize sequence (avoid currval failure)
		// This line ensures currval has a value
		String initSql = "SELECT setval(?, nextval(?))";
		try (PreparedStatement initPs = connection.prepareStatement(initSql)) {
			initPs.setString(1, sequenceName);
			initPs.setString(2, sequenceName);
			initPs.executeQuery();
		}

		// Step 2: Jump-style value retrieval (very fast!)
		String sql = "SELECT currval(?), setval(?, currval(?) + ?)";
		try (PreparedStatement ps = connection.prepareStatement(sql)) {
			ps.setString(1, sequenceName);
			ps.setString(2, sequenceName);
			ps.setString(3, sequenceName);
			ps.setLong(4, count);

			try (ResultSet rs = ps.executeQuery()) {
				rs.next();
				long start = rs.getLong(1) + 1; // currval is the old value, so +1

				List<Long> ids = new ArrayList<>(count);
				for (int i = 0; i < count; i++) {
					ids.add(start + i);
				}
				return ids;
			}
		}
	}

	/**
	 * Batch insert all types of indexes (optimized version: one COPY per type).
	 * This method groups all indexes by type, then executes one COPY FROM per type.
	 */
	@SuppressWarnings("unchecked")
	private void batchInsertAllTypesUsingCopy(Map<Class<?>, List<BaseResourceIndex>> allIndexesByType) {

		// Get database connection
		Session session = myEntityManager.unwrap(Session.class);
		Connection connection = session.doReturningWork(conn -> conn);

		// Key: Batch COPY, maximum 30,000 records per batch (safe value)
		final int BATCH_SIZE = 30000;

		try {
			// Use reflection to call PostgreSQL COPY
			Class<?> copyManagerClass = Class.forName("org.postgresql.copy.CopyManager");
			Class<?> baseConnectionClass = Class.forName("org.postgresql.core.BaseConnection");

			Object copyManager = copyManagerClass
					.getConstructor(baseConnectionClass)
					.newInstance(connection.unwrap(baseConnectionClass));

			// Process by type, one COPY per type
			for (Map.Entry<Class<?>, List<BaseResourceIndex>> entry : allIndexesByType.entrySet()) {
				Class<?> indexType = entry.getKey();
				List<BaseResourceIndex> indexes = entry.getValue();

				if (indexes.isEmpty()) {
					continue;
				}

				ourLog.debug(
						"Batch copying {} indexes of type {} (split into batches of {})",
						indexes.size(),
						indexType.getSimpleName(),
						BATCH_SIZE);

				// Pre-generate SP_ID/PID for all indexes
				String sequenceName = getSequenceNameForIndexType(indexType);
				if (sequenceName != null) {
					List<Long> spIds = preGenerateSpIds(connection, sequenceName, indexes.size());
					for (int i = 0; i < indexes.size(); i++) {
						indexes.get(i).setId(spIds.get(i));
					}
				}

				// 分批處理
				for (int i = 0; i < indexes.size(); i += BATCH_SIZE) {
					int end = Math.min(i + BATCH_SIZE, indexes.size());
					List<BaseResourceIndex> batch = indexes.subList(i, end);

					ourLog.debug("Copying batch {}-{} of type {}", i + 1, end, indexType.getSimpleName());

					// Execute COPY based on type
					if (indexType == ResourceIndexedSearchParamToken.class) {
						copyTokenIndexes(copyManager, (List<ResourceIndexedSearchParamToken>) (List<?>) batch);
					} else if (indexType == ResourceIndexedSearchParamString.class) {
						copyStringIndexes(copyManager, (List<ResourceIndexedSearchParamString>) (List<?>) batch);
					} else if (indexType == ResourceIndexedSearchParamDate.class) {
						copyDateIndexes(copyManager, (List<ResourceIndexedSearchParamDate>) (List<?>) batch);
					} else if (indexType == ResourceIndexedSearchParamNumber.class) {
						copyNumberIndexes(copyManager, (List<ResourceIndexedSearchParamNumber>) (List<?>) batch);
					} else if (indexType == ResourceIndexedSearchParamQuantity.class) {
						copyQuantityIndexes(copyManager, (List<ResourceIndexedSearchParamQuantity>) (List<?>) batch);
					} else if (indexType == ResourceIndexedSearchParamQuantityNormalized.class) {
						copyQuantityNormalizedIndexes(
								copyManager, (List<ResourceIndexedSearchParamQuantityNormalized>) (List<?>) batch);
					} else if (indexType == ResourceIndexedSearchParamUri.class) {
						copyUriIndexes(copyManager, (List<ResourceIndexedSearchParamUri>) (List<?>) batch);
					} else if (indexType == ResourceIndexedSearchParamCoords.class) {
						copyCoordsIndexes(copyManager, (List<ResourceIndexedSearchParamCoords>) (List<?>) batch);
					} else if (indexType == ResourceLink.class) {
						copyLinkIndexes(copyManager, (List<ResourceLink>) (List<?>) batch);
					} else if (indexType == ResourceIndexedComboTokenNonUnique.class) {
						copyComboTokenNonUniqueIndexes(
								copyManager, (List<ResourceIndexedComboTokenNonUnique>) (List<?>) batch);
					} else if (indexType == ResourceIndexedComboStringUnique.class) {
						copyComboStringUniqueIndexes(
								copyManager, (List<ResourceIndexedComboStringUnique>) (List<?>) batch);
					} else {
						ourLog.warn("Unknown index type, using standard insert: {}", indexType.getSimpleName());
						insertUsingStandardMethod(batch);
					}
				}
			}

		} catch (Exception e) {
			throw new RuntimeException("Batch COPY failed", e);
		}
	}

	/**
	 * Inner class: used to store index data pending batch processing.
	 */
	private static class PendingIndexBatch {
		private final ResourceTable resourceEntity;
		private final List<BaseResourceIndex> indexesToAdd;

		public PendingIndexBatch(ResourceTable resourceEntity, List<BaseResourceIndex> indexesToAdd) {
			this.resourceEntity = resourceEntity;
			this.indexesToAdd = indexesToAdd;
		}

		public ResourceTable getResourceEntity() {
			return resourceEntity;
		}

		public List<BaseResourceIndex> getIndexesToAdd() {
			return indexesToAdd;
		}
	}
}

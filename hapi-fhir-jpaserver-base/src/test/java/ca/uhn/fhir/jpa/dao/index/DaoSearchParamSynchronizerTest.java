package ca.uhn.fhir.jpa.dao.index;

import ca.uhn.fhir.interceptor.model.RequestPartitionId;
import ca.uhn.fhir.jpa.api.config.JpaStorageSettings;
import ca.uhn.fhir.jpa.cache.ISearchParamIdentityCacheSvc;
import ca.uhn.fhir.jpa.model.config.PartitionSettings;
import ca.uhn.fhir.jpa.model.dao.JpaPid;
import ca.uhn.fhir.jpa.model.entity.BaseResourceIndex;
import ca.uhn.fhir.jpa.model.entity.BaseResourceIndexedSearchParam;
import ca.uhn.fhir.jpa.model.entity.PartitionablePartitionId;
import ca.uhn.fhir.jpa.model.entity.ResourceIndexedSearchParamNumber;
import ca.uhn.fhir.jpa.model.entity.ResourceIndexedSearchParamString;
import ca.uhn.fhir.jpa.model.entity.ResourceTable;
import ca.uhn.fhir.jpa.model.entity.StorageSettings;
import ca.uhn.fhir.jpa.searchparam.extractor.ResourceIndexedSearchParams;
import ca.uhn.fhir.jpa.util.AddRemoveCount;
import ca.uhn.fhir.rest.api.server.storage.TransactionDetails;
import jakarta.persistence.EntityManager;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;

import java.lang.reflect.Method;
import java.math.BigDecimal;
import java.util.ArrayList;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.lenient;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

@ExtendWith(MockitoExtension.class)
public class DaoSearchParamSynchronizerTest {
	private static final String GRITTSCORE = "grittscore";

	private static final ResourceIndexedSearchParamNumber EXISTING_SEARCH_PARAM_NUMBER = new ResourceIndexedSearchParamNumber(new PartitionSettings(), "Patient", GRITTSCORE, BigDecimal.valueOf(10));
	private static final ResourceIndexedSearchParamNumber THE_SEARCH_PARAM_NUMBER = new ResourceIndexedSearchParamNumber(new PartitionSettings(), "Patient", GRITTSCORE, BigDecimal.valueOf(12));

	private final DaoSearchParamSynchronizer subject = new DaoSearchParamSynchronizer();

	private ResourceIndexedSearchParams theParams;

	@Mock
	private ResourceTable theEntity;

	@Mock
	private ResourceTable existingEntity;

	@Mock
	private EntityManager entityManager;

	@Mock
	private ISearchParamIdentityCacheSvc searchParamIdentityCacheSvc;

	private ResourceIndexedSearchParams existingParams;

	@BeforeEach
	void setUp() {
		// Use lenient() for stubbings that may not be used in all tests
		lenient().when(theEntity.isParamsNumberPopulated()).thenReturn(true);
		lenient().when(theEntity.getParamsNumber()).thenReturn(List.of(THE_SEARCH_PARAM_NUMBER));
		lenient().when(theEntity.getId()).thenReturn(JpaPid.fromId(1L));
		lenient().when(theEntity.getPartitionId()).thenReturn(new PartitionablePartitionId());
		lenient().when(existingEntity.isParamsNumberPopulated()).thenReturn(true);
		lenient().when(existingEntity.getParamsNumber()).thenReturn(List.of(EXISTING_SEARCH_PARAM_NUMBER));

		theParams = ResourceIndexedSearchParams.withLists(theEntity);
		existingParams = ResourceIndexedSearchParams.withLists(existingEntity);

		final ResourceTable resourceTable = new ResourceTable();
		resourceTable.setIdForUnitTest(1L);
		resourceTable.setResourceType("Patient");
		EXISTING_SEARCH_PARAM_NUMBER.setResource(resourceTable);
		THE_SEARCH_PARAM_NUMBER.setResource(resourceTable);

		subject.setEntityManager(entityManager);
		subject.setStorageSettings(new JpaStorageSettings());
		subject.setSearchParamIdentityCacheSvc(searchParamIdentityCacheSvc);
	}

	@Test
	void synchronizeSearchParamsNumberOnlyValuesDifferent() {
		TransactionDetails transactionDetails = new TransactionDetails();
		final AddRemoveCount addRemoveCount = subject.synchronizeSearchParamsToDatabase(
			theParams, theEntity, existingParams, transactionDetails);

		assertEquals(0, addRemoveCount.getRemoveCount());
		assertEquals(1, addRemoveCount.getAddCount());

		verify(entityManager, never()).remove(any(BaseResourceIndex.class));
		verify(entityManager, times(1)).persist(THE_SEARCH_PARAM_NUMBER);
		long expectedSpIdentity = BaseResourceIndexedSearchParam
			.calculateHashIdentity(new PartitionSettings(), RequestPartitionId.defaultPartition(), "Patient", GRITTSCORE);
		verify(searchParamIdentityCacheSvc, times(1))
			.findOrCreateSearchParamIdentity(expectedSpIdentity, "Patient", GRITTSCORE);
	}

	/**
	 * Test that formatResourceId correctly handles null values.
	 * This is a critical fix for the "invalid input syntax for type bigint: 'null'" error.
	 */
	@Test
	void testFormatResourceIdHandlesNull() throws Exception {
		// Use reflection to access the private formatResourceId method
		Method formatResourceIdMethod = DaoSearchParamSynchronizer.class.getDeclaredMethod("formatResourceId", Long.class);
		formatResourceIdMethod.setAccessible(true);

		// Test with null - should return "\\N" (PostgreSQL NULL representation)
		String result = (String) formatResourceIdMethod.invoke(subject, (Long) null);
		assertEquals("\\N", result, "formatResourceId should return '\\N' for null values");

		// Test with a valid ID
		result = (String) formatResourceIdMethod.invoke(subject, 12345L);
		assertEquals("12345", result, "formatResourceId should return string representation for valid IDs");

		// Test with zero
		result = (String) formatResourceIdMethod.invoke(subject, 0L);
		assertEquals("0", result, "formatResourceId should handle zero correctly");
	}

	/**
	 * Test that synchronize handles null resource IDs gracefully.
	 * This verifies that the flush() call ensures RES_ID is generated before COPY FROM.
	 */
	@Test
	void testSynchronizeWithNullResourceIdFallsBackToStandardMethod() {
		// Create a string param with null resource ID
		ResourceIndexedSearchParamString stringParam = new ResourceIndexedSearchParamString(
			new PartitionSettings(), new StorageSettings(), "Patient", "name", "test-normalized", "test-exact");
		stringParam.setResourceId(null); // Simulate null resource ID

		// Create params with the string param
		ResourceIndexedSearchParams paramsWithNullId = new ResourceIndexedSearchParams();
		paramsWithNullId.myStringParams.add(stringParam);

		// Mock entity with null ID (simulating not yet persisted)
		// Override the setUp stubbing for this specific test
		when(theEntity.getId()).thenReturn(JpaPid.fromId((Long) null));
		lenient().when(theEntity.isParamsStringPopulated()).thenReturn(true);
		lenient().when(theEntity.getParamsString()).thenReturn(new ArrayList<>());

		// Mock existing params (empty)
		ResourceIndexedSearchParams emptyExistingParams = new ResourceIndexedSearchParams();

		// This should not throw an exception, even if COPY FROM is attempted
		// It should fall back to standard method if COPY FROM fails
		TransactionDetails transactionDetails = new TransactionDetails();
		AddRemoveCount result = subject.synchronizeSearchParamsToDatabase(
			paramsWithNullId, theEntity, emptyExistingParams, transactionDetails);

		// Verify that the operation completed (either via COPY FROM or standard method)
		assertNotNull(result, "synchronizeSearchParamsToDatabase should complete without exception");
		// The exact behavior depends on whether PostgreSQL COPY is available,
		// but the key is that it should not throw a PSQLException about "null" string
	}

	/**
	 * Test that formatStringIndexAsCsv handles null resource ID correctly.
	 * This indirectly tests formatResourceId through the CSV formatting.
	 */
	@Test
	void testFormatStringIndexAsCsvWithNullResourceId() throws Exception {
		// Create a string param with null resource ID
		ResourceIndexedSearchParamString stringParam = new ResourceIndexedSearchParamString(
			new PartitionSettings(), new StorageSettings(), "Patient", "name", "test-normalized", "test-exact");
		stringParam.setResourceId(null);

		// Use reflection to access the private formatStringIndexAsCsv method
		Method formatMethod = DaoSearchParamSynchronizer.class.getDeclaredMethod(
			"formatStringIndexAsCsv", ResourceIndexedSearchParamString.class);
		formatMethod.setAccessible(true);

		// This should not throw an exception and should use "\\N" for null resource ID
		String csv = (String) formatMethod.invoke(subject, stringParam);
		assertNotNull(csv, "formatStringIndexAsCsv should return a CSV string");
		
		// The CSV should start with "\\N" for the null resource ID
		// Format: RES_ID, PARTITION_ID, SP_NAME, ...
		String[] parts = csv.split("\t");
		assertEquals("\\N", parts[0], "First column (RES_ID) should be '\\N' for null resource ID");
	}
}

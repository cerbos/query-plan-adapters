/*
 * Copyright 2021-2026 Zenauth Ltd.
 * SPDX-License-Identifier: Apache-2.0
 */

package dev.cerbos.queryplan.springdata.testmodel;

import jakarta.persistence.CascadeType;
import jakarta.persistence.CollectionTable;
import jakarta.persistence.Column;
import jakarta.persistence.ElementCollection;
import jakarta.persistence.Embedded;
import jakarta.persistence.Entity;
import jakarta.persistence.EnumType;
import jakarta.persistence.Enumerated;
import jakarta.persistence.Id;
import jakarta.persistence.JoinColumn;
import jakarta.persistence.JoinTable;
import jakarta.persistence.ManyToMany;
import jakarta.persistence.ManyToOne;
import jakarta.persistence.OneToMany;
import jakarta.persistence.OneToOne;
import jakarta.persistence.Table;

import java.time.Instant;
import java.time.LocalDateTime;
import java.time.OffsetDateTime;
import java.math.BigDecimal;
import java.time.LocalDate;
import java.util.ArrayList;
import java.util.UUID;
import java.util.List;

@Entity
@Table(name = "resources")
public class ResourceEntity {

    @Id
    @Column(name = "id")
    private String id;

    @Column(name = "oid")
    private String oid;

    @Column(name = "a_bool")
    private Boolean aBool;

    @Column(name = "a_string")
    private String aString;

    @Column(name = "a_number")
    private Integer aNumber;

    // Fractional values (the corpus has -0.6), which the Integer aNumber column cannot hold.
    @Column(name = "a_double")
    private Double aDouble;

    @Column(name = "a_optional_string")
    private String aOptionalString;

    @Column(name = "created_by")
    private String createdBy;

    // The adapter compares timestamp() only against Instant and OffsetDateTime. localCreatedAt
    // is here to test the error for a LocalDateTime column, which has no time zone.
    @Column(name = "created_at")
    private Instant createdAt;

    @Column(name = "updated_at")
    private OffsetDateTime updatedAt;

    @Column(name = "local_created_at")
    private LocalDateTime localCreatedAt;

    @Column(name = "scope")
    private String scope;

    /** Declared in the corpus order: published, draft, archived. */
    public enum Status { published, draft, archived }

    @Enumerated(EnumType.STRING)
    @Column(name = "a_status")
    private Status aStatus;

    @Column(name = "a_uuid")
    private UUID aUuid;

    @Column(name = "an_object_id")
    private String anObjectId;

    @Column(name = "a_float")
    private Float aFloat;

    @Column(name = "a_char", columnDefinition = "char(5)")
    private String aChar;

    @Column(name = "a_letter")
    private Character aLetter;

    @Column(name = "a_date")
    private LocalDate aDate;

    @Column(name = "a_decimal", precision = 12, scale = 2)
    private BigDecimal aDecimal;

    @ElementCollection
    @CollectionTable(name = "resource_owned_by", joinColumns = @JoinColumn(name = "resource_id"))
    @Column(name = "owner")
    private List<String> ownedBy = new ArrayList<>();

    @ElementCollection
    @CollectionTable(name = "resource_tag_names", joinColumns = @JoinColumn(name = "resource_id"))
    @Column(name = "tag_name")
    private List<String> tagNames = new ArrayList<>();

    @OneToMany(mappedBy = "resource", cascade = CascadeType.ALL, orphanRemoval = true)
    private List<TagEntity> tags = new ArrayList<>();

    // One related row per element; see NumberListElementEntity. Seeded by the adversarial suite.
    @OneToMany(mappedBy = "resource", cascade = CascadeType.ALL, orphanRemoval = true)
    private List<NumberListElementEntity> aNumberList = new ArrayList<>();

    @OneToMany(mappedBy = "resource", cascade = CascadeType.ALL, orphanRemoval = true)
    private List<BoolListElementEntity> aBoolList = new ArrayList<>();

    @ManyToMany
    @JoinTable(name = "resource_category",
            joinColumns = @JoinColumn(name = "resource_id"),
            inverseJoinColumns = @JoinColumn(name = "category_id"))
    private List<CategoryEntity> categories = new ArrayList<>();

    @ManyToOne
    @JoinColumn(name = "creator_id")
    private OwnerEntity creator;

    @Embedded
    private NestedEmbeddable nested;

    // The corpus's to-one relation, a separate table reached through a join (unlike `nested`).
    // Seeded by the adversarial suite.
    @OneToOne(mappedBy = "resource")
    private AdversarialParentEntity parent;

    @ManyToOne
    @JoinColumn(name = "peer_id")
    private ResourceEntity peer;

    @OneToOne
    @JoinColumn(name = "step_parent_id", unique = true)
    private AdversarialParentEntity stepParent;

    public ResourceEntity() {}

    public ResourceEntity(String id) {
        this.id = id;
    }

    public void setaStatus(Status aStatus) { this.aStatus = aStatus; }
    public void setaUuid(UUID aUuid) { this.aUuid = aUuid; }
    public void setAnObjectId(String anObjectId) { this.anObjectId = anObjectId; }
    public void setaFloat(Float aFloat) { this.aFloat = aFloat; }
    public void setaChar(String aChar) { this.aChar = aChar; }
    public void setaLetter(Character aLetter) { this.aLetter = aLetter; }
    public void setaDate(LocalDate aDate) { this.aDate = aDate; }
    public void setaDecimal(BigDecimal aDecimal) { this.aDecimal = aDecimal; }
    public String getId() { return id; }
    public void setId(String id) { this.id = id; }
    public String getOid() { return oid; }
    public void setOid(String oid) { this.oid = oid; }
    public Boolean getaBool() { return aBool; }
    public void setaBool(Boolean aBool) { this.aBool = aBool; }
    public String getaString() { return aString; }
    public void setaString(String aString) { this.aString = aString; }
    public Integer getaNumber() { return aNumber; }
    public void setaNumber(Integer aNumber) { this.aNumber = aNumber; }
    public Double getaDouble() { return aDouble; }
    public void setaDouble(Double aDouble) { this.aDouble = aDouble; }
    public String getaOptionalString() { return aOptionalString; }
    public void setaOptionalString(String aOptionalString) { this.aOptionalString = aOptionalString; }
    public String getCreatedBy() { return createdBy; }
    public void setCreatedBy(String createdBy) { this.createdBy = createdBy; }
    public Instant getCreatedAt() { return createdAt; }
    public void setCreatedAt(Instant createdAt) { this.createdAt = createdAt; }
    public OffsetDateTime getUpdatedAt() { return updatedAt; }
    public void setUpdatedAt(OffsetDateTime updatedAt) { this.updatedAt = updatedAt; }
    public LocalDateTime getLocalCreatedAt() { return localCreatedAt; }
    public void setLocalCreatedAt(LocalDateTime localCreatedAt) { this.localCreatedAt = localCreatedAt; }
    public String getScope() { return scope; }
    public void setScope(String scope) { this.scope = scope; }
    public List<String> getOwnedBy() { return ownedBy; }
    public void setOwnedBy(List<String> ownedBy) { this.ownedBy = ownedBy; }
    public List<String> getTagNames() { return tagNames; }
    public void setTagNames(List<String> tagNames) { this.tagNames = tagNames; }
    public List<TagEntity> getTags() { return tags; }
    public void setTags(List<TagEntity> tags) { this.tags = tags; }
    public List<CategoryEntity> getCategories() { return categories; }
    public void setCategories(List<CategoryEntity> categories) { this.categories = categories; }
    public OwnerEntity getCreator() { return creator; }
    public void setCreator(OwnerEntity creator) { this.creator = creator; }
    public NestedEmbeddable getNested() { return nested; }
    public void setNested(NestedEmbeddable nested) { this.nested = nested; }
    public AdversarialParentEntity getParent() { return parent; }
    public void setParent(AdversarialParentEntity parent) { this.parent = parent; }
    public ResourceEntity getPeer() { return peer; }
    public void setPeer(ResourceEntity peer) { this.peer = peer; }
    public AdversarialParentEntity getStepParent() { return stepParent; }
    public void setStepParent(AdversarialParentEntity stepParent) { this.stepParent = stepParent; }

    public List<NumberListElementEntity> getaNumberList() { return aNumberList; }
    public List<BoolListElementEntity> getaBoolList() { return aBoolList; }

    public ResourceEntity addNumberListElement(Double element) {
        NumberListElementEntity e = new NumberListElementEntity(element, this);
        e.setPosition(aNumberList.size());
        aNumberList.add(e);
        return this;
    }

    public ResourceEntity addBoolListElement(Boolean element) {
        BoolListElementEntity e = new BoolListElementEntity(element, this);
        e.setPosition(aBoolList.size());
        aBoolList.add(e);
        return this;
    }

    public ResourceEntity addTag(String tagId, String tagName) {
        TagEntity t = new TagEntity(tagId, tagName, this);
        t.setPosition(tags.size());
        tags.add(t);
        return this;
    }
}

package com.example.adevent.app.adapter.out.persistence;

import org.springframework.data.jpa.repository.JpaRepository;

/**
 * 실패 이벤트 JPA Repository.
 *
 * Spring Data가 JpaRepository 상속만으로 CRUD + Pageable 조회를 자동 생성.
 * → findAll(Pageable)을 DlqAdminController에서 사용.
 */
public interface FailedEventJpaRepository extends JpaRepository<FailedEventJpaEntity, Long> {
}
